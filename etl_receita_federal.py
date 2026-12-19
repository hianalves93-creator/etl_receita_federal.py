"""ETL Receita Federal - Dados Abertos CNPJ (Brasil inteiro).

Baixa o snapshot mensal mais recente do portal de arquivos da Receita
(Empresas, Estabelecimentos, Simples, Cnaes e Municipios, incluindo
empresas baixadas/inaptas), carrega nas tabelas cruas rf_* no Postgres
via COPY e, ao final, monta a tabela `empresas` no formato do app
Radar Empresarial (inaptas, suspensas e baixadas, já cruzada).

Variáveis de ambiente:
  DATABASE_URL  (obrigatória) URL do Postgres.
  ETL_MES       (opcional) mês no formato AAAA-MM; padrão: mais recente.
  ETL_TABELAS   (opcional) lista separada por vírgula para rodar só parte
                (ex.: "rf_cnaes,rf_municipios" para teste rápido).
"""

from __future__ import annotations

import csv
import io
import os
import re
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import psycopg2
import requests

WEBDAV = "https://arquivos.receitafederal.gov.br/public.php/webdav/Dados/Cadastros/CNPJ/"
# Token público do compartilhamento de Dados Abertos da Receita (usuário
# WebDAV, senha vazia). Não é credencial privada.
SHARE_TOKEN = "gn672Ad4CF8N6TK"

# tabela -> (prefixo dos zips, colunas na ordem do layout oficial)
TABELAS: dict[str, tuple[str, list[str]]] = {
    "rf_empresas": ("Empresas", [
        "cnpj_basico", "razao_social", "natureza_juridica",
        "qualificacao_responsavel", "capital_social", "porte",
        "ente_federativo",
    ]),
    "rf_estabelecimentos": ("Estabelecimentos", [
        "cnpj_basico", "cnpj_ordem", "cnpj_dv", "matriz_filial",
        "nome_fantasia", "situacao_cadastral", "data_situacao_cadastral",
        "motivo_situacao_cadastral", "nome_cidade_exterior", "pais",
        "data_inicio_atividade", "cnae_fiscal_principal",
        "cnae_fiscal_secundaria", "tipo_logradouro", "logradouro", "numero",
        "complemento", "bairro", "cep", "uf", "municipio", "ddd_1",
        "telefone_1", "ddd_2", "telefone_2", "ddd_fax", "fax",
        "correio_eletronico", "situacao_especial", "data_situacao_especial",
    ]),
    "rf_simples": ("Simples", [
        "cnpj_basico", "opcao_simples", "data_opcao_simples",
        "data_exclusao_simples", "opcao_mei", "data_opcao_mei",
        "data_exclusao_mei",
    ]),
    "rf_cnaes": ("Cnaes", ["codigo", "descricao"]),
    "rf_municipios": ("Municipios", ["codigo", "descricao"]),
}

INDICES = {
    "rf_empresas": ["CREATE UNIQUE INDEX ON rf_empresas (cnpj_basico)"],
    "rf_estabelecimentos": [
        "CREATE UNIQUE INDEX ON rf_estabelecimentos (cnpj)",
        "CREATE INDEX ON rf_estabelecimentos (uf)",
        "CREATE INDEX ON rf_estabelecimentos (situacao_cadastral)",
        "CREATE INDEX ON rf_estabelecimentos (cnae_fiscal_principal)",
    ],
    "rf_simples": ["CREATE UNIQUE INDEX ON rf_simples (cnpj_basico)"],
    "rf_cnaes": ["CREATE UNIQUE INDEX ON rf_cnaes (codigo)"],
    "rf_municipios": ["CREATE UNIQUE INDEX ON rf_municipios (codigo)"],
}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def sessao() -> requests.Session:
    s = requests.Session()
    s.auth = (SHARE_TOKEN, "")
    s.headers["User-Agent"] = "etl-receita-federal/1.0"
    return s


def listar(s: requests.Session, caminho: str) -> list[str]:
    r = s.request("PROPFIND", WEBDAV + caminho, headers={"Depth": "1"}, timeout=120)
    r.raise_for_status()
    nomes = []
    for href in re.findall(r"<d:href>([^<]+)</d:href>", r.text):
        nome = href.rstrip("/").split("/")[-1]
        if nome and nome != caminho.rstrip("/").split("/")[-1]:
            nomes.append(nome)
    return nomes


def mes_mais_recente(s: requests.Session) -> str:
    meses = sorted(m for m in listar(s, "") if re.fullmatch(r"\d{4}-\d{2}", m))
    if not meses:
        raise RuntimeError("Nenhuma pasta mensal encontrada no portal da Receita.")
    return meses[-1]


def baixar(s: requests.Session, mes: str, arquivo: str, destino: Path) -> None:
    url = f"{WEBDAV}{mes}/{arquivo}"
    for tentativa in range(1, 4):
        try:
            with s.get(url, stream=True, timeout=300) as r:
                r.raise_for_status()
                with open(destino, "wb") as f:
                    for bloco in r.iter_content(chunk_size=1024 * 1024):
                        f.write(bloco)
            return
        except requests.RequestException as e:
            if tentativa == 3:
                raise
            log(f"  download de {arquivo} falhou ({e}); tentando de novo em 30s")
            time.sleep(30)


class Latin1ParaUtf8(io.RawIOBase):
    """Converte o fluxo latin-1 do CSV da Receita para UTF-8 em blocos."""

    def __init__(self, bruto):
        self.bruto = bruto
        self.buffer = b""

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while len(self.buffer) < len(b):
            bloco = self.bruto.read(1024 * 1024)
            if not bloco:
                break
            self.buffer += bloco.decode("latin-1").encode("utf-8")
        n = min(len(b), len(self.buffer))
        b[:n] = self.buffer[:n]
        self.buffer = self.buffer[n:]
        return n


def criar_carga(cur, tabela: str, colunas: list[str]) -> None:
    cols = ", ".join(f"{c} text" for c in colunas)
    extra = ""
    if tabela == "rf_estabelecimentos":
        extra = (", cnpj text GENERATED ALWAYS AS "
                 "(cnpj_basico || cnpj_ordem || cnpj_dv) STORED")
    cur.execute(f"DROP TABLE IF EXISTS {tabela}_carga")
    cur.execute(f"CREATE UNLOGGED TABLE {tabela}_carga ({cols}{extra})")


def carregar_zip(cur, tabela: str, colunas: list[str], caminho: Path) -> int:
    total = 0
    with zipfile.ZipFile(caminho) as z:
        for nome in z.namelist():
            if nome.endswith("/"):
                continue
            with z.open(nome) as bruto:
                fluxo = io.BufferedReader(Latin1ParaUtf8(bruto), buffer_size=1024 * 1024)
                cur.copy_expert(
                    f"COPY {tabela}_carga ({', '.join(colunas)}) FROM STDIN "
                    "WITH (FORMAT csv, DELIMITER ';', QUOTE '\"', ENCODING 'UTF8')",
                    fluxo,
                )
                total += cur.rowcount
    return total


def trocar_tabela(cur, tabela: str) -> None:
    cur.execute(f"DROP TABLE IF EXISTS {tabela} CASCADE")
    cur.execute(f"ALTER TABLE {tabela}_carga RENAME TO {tabela}")
    cur.execute(f"ALTER TABLE {tabela} SET LOGGED")
    for ddl in INDICES[tabela]:
        log(f"  índice: {ddl}")
        cur.execute(ddl)
    cur.execute(f"ANALYZE {tabela}")



def montar_radar(cur) -> None:
    """Monta a tabela `empresas` no formato do app Radar Empresarial.

    Cruza as tabelas cruas rf_* e guarda só inaptas (04), suspensas (03)
    e baixadas (08), preservando a marcação nao_contatar (LGPD) da carga
    anterior.
    """
    log("radar: montando tabela empresas (inaptas, suspensas e baixadas)")
    # Na primeira carga a tabela do app ainda não existe.
    cur.execute("CREATE TABLE IF NOT EXISTS empresas "
                "(cnpj text, nao_contatar boolean DEFAULT false)")
    cur.execute("DROP TABLE IF EXISTS empresas_carga")
    cur.execute("""
        CREATE UNLOGGED TABLE empresas_carga AS
        SELECT
            est.cnpj,
            emp.razao_social,
            NULLIF(est.nome_fantasia, '') AS nome_fantasia,
            CASE est.situacao_cadastral
                WHEN '03' THEN 'SUSPENSA'
                WHEN '04' THEN 'INAPTA'
                WHEN '08' THEN 'BAIXADA'
            END AS situacao,
            CASE WHEN est.data_situacao_cadastral ~ '^[0-9]{8}$'
                      AND est.data_situacao_cadastral <> '00000000'
                 THEN to_date(est.data_situacao_cadastral, 'YYYYMMDD') END
                AS data_situacao,
            NULLIF(est.motivo_situacao_cadastral, '') AS motivo_situacao,
            CASE WHEN est.data_inicio_atividade ~ '^[0-9]{8}$'
                      AND est.data_inicio_atividade <> '00000000'
                 THEN to_date(est.data_inicio_atividade, 'YYYYMMDD') END
                AS data_abertura,
            emp.natureza_juridica,
            emp.porte,
            COALESCE(sim.opcao_mei = 'S', false) AS is_mei,
            est.cnae_fiscal_principal AS cnae_principal,
            NULLIF(est.cnae_fiscal_secundaria, '') AS cnaes_secundarios,
            NULLIF(concat_ws(', ',
                NULLIF(concat_ws(' ', est.tipo_logradouro, est.logradouro), ''),
                NULLIF(est.numero, ''),
                NULLIF(est.complemento, ''),
                NULLIF(est.bairro, '')), '') AS endereco,
            mun.descricao AS municipio,
            est.uf,
            NULLIF(est.cep, '') AS cep,
            NULLIF(concat(est.ddd_1, est.telefone_1), '') AS telefone,
            NULLIF(est.correio_eletronico, '') AS email,
            COALESCE(antiga.nao_contatar, false) AS nao_contatar,
            'Receita Federal - Dados Abertos CNPJ' AS fonte,
            now() AS atualizado_em
        FROM rf_estabelecimentos est
        JOIN rf_empresas emp ON emp.cnpj_basico = est.cnpj_basico
        LEFT JOIN rf_simples sim ON sim.cnpj_basico = est.cnpj_basico
        LEFT JOIN rf_municipios mun ON mun.codigo = est.municipio
        LEFT JOIN empresas antiga ON antiga.cnpj = est.cnpj
        WHERE est.situacao_cadastral IN ('03', '04', '08')
    """)
    cur.execute("SELECT count(*) FROM empresas_carga")
    log(f"radar: {cur.fetchone()[0]:,} empresas inaptas/suspensas/baixadas")
    cur.execute("DROP TABLE IF EXISTS empresas CASCADE")
    cur.execute("ALTER TABLE empresas_carga RENAME TO empresas")
    cur.execute("ALTER TABLE empresas SET LOGGED")
    for ddl in [
        "CREATE UNIQUE INDEX ON empresas (cnpj)",
        "CREATE INDEX ON empresas (uf)",
        "CREATE INDEX ON empresas (situacao)",
        "CREATE INDEX ON empresas (is_mei)",
        "CREATE INDEX ON empresas (municipio)",
        "CREATE INDEX ON empresas (cnae_principal)",
    ]:
        log(f"  índice: {ddl}")
        cur.execute(ddl)
    cur.execute("ANALYZE empresas")
    log("radar: tabela empresas pronta para o app")


def main() -> int:
    database_url = os.environ.get("DATABASE_URL", "").strip()
    if not database_url:
        print("ERRO: DATABASE_URL não definida. Cadastre o segredo "
              "DATABASE_URL em Settings > Secrets and variables > Actions.",
              file=sys.stderr)
        return 1

    selecionadas = [t.strip() for t in os.environ.get("ETL_TABELAS", "").split(",") if t.strip()]
    tabelas = selecionadas or list(TABELAS)
    desconhecidas = [t for t in tabelas if t not in TABELAS]
    if desconhecidas:
        print(f"ERRO: tabelas desconhecidas: {desconhecidas}", file=sys.stderr)
        return 1

    s = sessao()
    mes = os.environ.get("ETL_MES", "").strip() or mes_mais_recente(s)
    arquivos = listar(s, f"{mes}/")
    log(f"Snapshot {mes}: {len(arquivos)} arquivos no portal da Receita.")

    conn = psycopg2.connect(database_url)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for tabela in tabelas:
                prefixo, colunas = TABELAS[tabela]
                zips = sorted(a for a in arquivos
                              if a.startswith(prefixo) and a.endswith(".zip"))
                if not zips:
                    raise RuntimeError(f"Nenhum arquivo {prefixo}*.zip em {mes}.")
                log(f"{tabela}: {len(zips)} arquivo(s)")
                criar_carga(cur, tabela, colunas)
                linhas = 0
                with tempfile.TemporaryDirectory() as tmp:
                    for arquivo in zips:
                        destino = Path(tmp) / arquivo
                        log(f"  baixando {arquivo}")
                        baixar(s, mes, arquivo, destino)
                        log(f"  carregando {arquivo}")
                        linhas += carregar_zip(cur, tabela, colunas, destino)
                        destino.unlink()
                        log(f"  {tabela}: {linhas:,} linhas até agora")
                log(f"{tabela}: {linhas:,} linhas; trocando tabela e criando índices")
                trocar_tabela(cur, tabela)
                log(f"{tabela}: pronto")
            necessarias = {"rf_empresas", "rf_estabelecimentos",
                           "rf_simples", "rf_municipios"}
            if necessarias.issubset(tabelas):
                montar_radar(cur)
            else:
                log("radar: carga parcial, tabela empresas do app não foi remontada")
    finally:
        conn.close()
    log(f"ETL concluído (snapshot {mes}).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
