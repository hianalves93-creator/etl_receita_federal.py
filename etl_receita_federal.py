"""ETL Receita Federal - Dados Abertos CNPJ (Brasil inteiro).

Baixa o snapshot mensal mais recente do portal de arquivos da Receita
(Empresas, Estabelecimentos, Simples, Cnaes e Municipios, incluindo
empresas baixadas/inaptas), carrega em tabelas de carga no Postgres
via COPY e troca pelas tabelas finais numa transação.

Variáveis de ambiente:
  DATABASE_URL  (obrigatória) URL do Postgres.
  ETL_MES       (opcional) mês no formato AAAA-MM; padrão: mais recente.
  ETL_TABELAS   (opcional) lista separada por vírgula para rodar só parte
                (ex.: "cnaes,municipios" para teste rápido).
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
    "empresas": ("Empresas", [
        "cnpj_basico", "razao_social", "natureza_juridica",
        "qualificacao_responsavel", "capital_social", "porte",
        "ente_federativo",
    ]),
    "estabelecimentos": ("Estabelecimentos", [
        "cnpj_basico", "cnpj_ordem", "cnpj_dv", "matriz_filial",
        "nome_fantasia", "situacao_cadastral", "data_situacao_cadastral",
        "motivo_situacao_cadastral", "nome_cidade_exterior", "pais",
        "data_inicio_atividade", "cnae_fiscal_principal",
        "cnae_fiscal_secundaria", "tipo_logradouro", "logradouro", "numero",
        "complemento", "bairro", "cep", "uf", "municipio", "ddd_1",
        "telefone_1", "ddd_2", "telefone_2", "ddd_fax", "fax",
        "correio_eletronico", "situacao_especial", "data_situacao_especial",
    ]),
    "simples": ("Simples", [
        "cnpj_basico", "opcao_simples", "data_opcao_simples",
        "data_exclusao_simples", "opcao_mei", "data_opcao_mei",
        "data_exclusao_mei",
    ]),
    "cnaes": ("Cnaes", ["codigo", "descricao"]),
    "municipios": ("Municipios", ["codigo", "descricao"]),
}

INDICES = {
    "empresas": ["CREATE UNIQUE INDEX ON empresas (cnpj_basico)"],
    "estabelecimentos": [
        "CREATE UNIQUE INDEX ON estabelecimentos (cnpj)",
        "CREATE INDEX ON estabelecimentos (uf)",
        "CREATE INDEX ON estabelecimentos (situacao_cadastral)",
        "CREATE INDEX ON estabelecimentos (cnae_fiscal_principal)",
    ],
    "simples": ["CREATE UNIQUE INDEX ON simples (cnpj_basico)"],
    "cnaes": ["CREATE UNIQUE INDEX ON cnaes (codigo)"],
    "municipios": ["CREATE UNIQUE INDEX ON municipios (codigo)"],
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
    if tabela == "estabelecimentos":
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
    finally:
        conn.close()
    log(f"ETL concluído (snapshot {mes}).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
