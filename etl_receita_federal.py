"""
ETL OFICIAL - DADOS ABERTOS DO CNPJ (RECEITA FEDERAL)
-----------------------------------------------------
Fonte oficial: https://dadosabertos.rfb.gov.br/CNPJ/
Objetivo: Baixar, descompactar, interpretar os layouts oficiais da Receita Federal
e carregar empresas (foco em INAPTAS, SUSPENSAS e MEI/SIMEI) em lote no PostgreSQL/Supabase.
"""

Importação os
Importação re
Importação zipfile
Importação pedidos Importação Pandas como PD Importação psycopg2
de psycopg2.extras Importação execute_values
de dotenv Importação load_dotenv

load_dotenv()

RFB_BASE_URL = "https://dadosabertos.rfb.gov.br/CNPJ/"
DOWNLOAD_DIR = "./dados_rfb"
DATABASE_URL = os.getenv("DATABASE_URL")

SITUACAO_MAP = {
    "01": "ZERO",
    "02": "ATIVA",
    "03": "SUSPENSA",
    "04": "INAPTA",
    "08": "DESCENT",
}

def obter_competencia_mais_recente() -> str:
    """Consulta o índice oficial da Receita Federal e retorna a pasta YYYY-MM mais recente."""
    resp = requests.get(RFB_BASE_URL, timeout=30)
    resp.raise_for_status()
    pastas = resolvido(Conjunto(re.findall(r'(\d{4}-\d{2})/', resp.text)))
    se Não Pastas: Raise RuntimeError("Não foi possível identificar a competência mais recente.")
    retorno pastas[-1]

def baixar_e_descompactar(url: str, destino_dir: str) -> list[str]:
    """Baixa um arquivo .zip da Receita Federal em streaming e descompacta."""
    os.makedirs(destino_dir, exist_ok=Verdade)
    nome_zip = url.split("/")[-1]
 caminho_zip = os.path.join(destino_dir, nome_zip)

print(f"Baixando {nome_zip}...")
    com requests.get(url, stream=Verdade, timeout=120) como r:
        r.raise_for_status()
        com abrir(caminho_zip, "wb") como f:
            para pedaço em r.iter_content(chunk_size=1024 * 1024):
                se Chunk:
 f.write (chunk)

print(f"Descompactando {nome_zip}...")
    arquivos = []
    com zipfile. ZipFile(caminho_zip, "r") como z:
        para membro em z.namelist():
            z.extract(membro, destino_dir)
            arquivos.append(os.path.join(destino_dir, membro))
    retorno arquivos

def carregar_lote_estabelecimentos(caminho_csv: str, conn, situacoes_alvo=("03", "04"), chunk_size=50000):
    """Lê Estabelecimentos em lotes (chunks), filtra SUSPENSAS ('03') e INAPTAS ('04') e faz upsert."""
    colunas = [
        "cnpj_basico", "cnpj_ordem", "cnpj_dv", "matriz_filial", "nome_fantasia",
        "situacao_cadastral", "data_situacao", "motivo_situacao", "cidade_exterior",
        "pais", "data_inicio", "cnae_principal", "cnae_secundario", "tipo_logradouro",
        "logradouro", "numero", "complemento", "bairro", "cep", "uf", "municipio",
        "ddd1", "telefone1", "ddd2", "telefone2", "ddd_fax", "fax", "email",
        "situacao_especial", "data_situacao_especial"
    ]

    sql_upsert = """
        INSERT INTO empresas (
            cnpj, nome_fantasia, situacao, data_situacao, motivo_situacao,
            data_abertura, cnae_principal, uf, municipio, cep, telefone, email, fonte, atualizado_em
        ) VALUES %s
        ON CONFLICT (cnpj) DO UPDATE SET
            nome_fantasia = EXCLUDED.nome_fantasia,
            situacao = EXCLUDED.situacao,
            data_situacao = EXCLUDED.data_situacao,
            motivo_situacao = EXCLUDED.motivo_situacao,
            telefone = EXCLUDED.telefone,
            email = EXCLUDED.email,
            atualizado_em = NOW();
    """

    total_inseridos = 0
    with conn.cursor() as cur:
        for chunk in pd.read_csv(
            caminho_csv, sep=";", encoding="latin1", dtype=str,
            names=colunas, chunksize=chunk_size, low_memory=False
        ):
            filtrado = chunk[chunk["situacao_cadastral"].isin(situacoes_alvo)].copy()
            if filtrado.empty:
                continue

            filtrado["cnpj"] = filtrado["cnpj_basico"] + filtrado["cnpj_ordem"] + filtrado["cnpj_dv"]
            filtrado["situacao_label"] = filtrado["situacao_cadastral"].map(SITUACAO_MAP)
            filtrado["telefone"] = (filtrado["ddd1"].fillna("") + filtrado["telefone1"].fillna("")).str.strip()

            valores = [
                (
                    row.cnpj, row.nome_fantasia, row.situacao_label, row.data_situacao,
                    row.motivo_situacao, row.data_inicio, row.cnae_principal,
                    row.uf, row.municipio, row.cep, row.telefone, row.email,
                    "RECEITA FEDERAL - DADOS ABERTOS", pd.Timestamp.now().date()
                )
                for row in filtrado.itertuples(index=False)
            ]

            execute_values(cur, sql_upsert, valores, page_size=5000)
            conn.commit()
            total_inseridos += len(valores)
            print(f"Lote processado: {total_inseridos} empresas INAPTAS/SUSPENSAS atualizadas.")

def main():
    if not DATABASE_URL:
        raise EnvironmentError("Defina a variável de ambiente DATABASE_URL (PostgreSQL/Supabase).")

    competencia = obter_competencia_mais_recente()
    print(f"Competência mais recente identificada: {competencia}")

    url_estab = f"{RFB_BASE_URL}{competencia}/Estabelecimentos0.zip"
    arquivos = baixar_e_descompactar(url_estab, DOWNLOAD_DIR)

    conn = psycopg2.connect(DATABASE_URL)
    try:
        for arq in arquivos:
            carregar_lote_estabelecimentos(arq, conn)
    finally:
        conn.close()
        print("ETL concluído com sucesso.")

if __name__ == "__main__":
    main()
