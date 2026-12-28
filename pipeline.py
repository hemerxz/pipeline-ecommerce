"""Protótipo local do pipeline: fontes -> Bronze -> Silver -> Gold.
Dados 100% sintéticos. SQLite faz o papel do PostgreSQL (origem) e do DW."""
import hashlib, hmac, json, logging, os, random, shutil, sqlite3
from pathlib import Path
import pandas as pd

BASE = Path(__file__).parent / "dados"
SRC, BRONZE, SILVER, GOLD, QUAR = (BASE / n for n in
    ("fontes", "bronze", "silver", "gold", "quarentena"))
# Em produção a chave vem do AWS Secrets Manager; o padrão serve só para a demo
SALT = os.getenv("PII_KEY", "chave-apenas-para-demonstracao").encode()
logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(message)s")
log = logging.getLogger("pipeline")

def gerar_fontes():
    random.seed(42)
    SRC.mkdir(parents=True)
    clientes = [(i, f"Cliente {i}", f"cliente{i}@exemplo.com",
                 random.choice(["ES", "SP", "RJ", "MG"])) for i in range(1, 101)]
    pedidos = []
    for i in range(1, 501):
        pedidos.append((i, random.randint(1, 100), f"2026-11-{random.randint(1,30):02d}",
            round(random.uniform(30, 900), 2), random.choice(["pago", "PAGO ", "cancelado"]),
            random.choice(["google", "meta", "email"])))
    pedidos += pedidos[:8]                                        # duplicados
    pedidos += [(501, 999, "2026-11-10", 120.0, "pago", "meta"),  # cliente inexistente
                (502, 5, "2026-11-11", -50.0, "pago", "google")]  # valor negativo
    with sqlite3.connect(SRC / "erp.db") as con:
        pd.DataFrame(clientes, columns=["id_cliente", "nome", "email", "uf"]).to_sql(
            "clientes", con, index=False)
        pd.DataFrame(pedidos, columns=["id_pedido", "id_cliente", "data", "valor",
            "status", "canal"]).to_sql("pedidos", con, index=False)
    api = [{"canal": c, "data": f"2026-11-{d:02d}", "custo": round(random.uniform(50, 300), 2)}
           for c in ("google", "meta", "email") for d in range(1, 31)]
    (SRC / "api_marketing.json").write_text(json.dumps(api))
    pd.DataFrame({"id_pedido": range(1, 501),
        "dias_entrega": [random.randint(1, 12) for _ in range(500)]}).to_csv(
        SRC / "logistica.csv", index=False)

def extrair():
    """Bronze: cópia fiel das origens, sem alterar valores."""
    BRONZE.mkdir(parents=True)
    with sqlite3.connect(SRC / "erp.db") as con:
        for t in ("clientes", "pedidos"):
            pd.read_sql(f"SELECT * FROM {t}", con).to_csv(BRONZE / f"{t}.csv", index=False)
    pd.DataFrame(json.loads((SRC / "api_marketing.json").read_text())).to_csv(
        BRONZE / "marketing.csv", index=False)
    shutil.copy(SRC / "logistica.csv", BRONZE / "logistica.csv")
    for f in sorted(BRONZE.glob("*.csv")):
        log.info("bronze %-14s %4d linhas", f.stem, len(pd.read_csv(f)))

def pseudonimizar(valor: str) -> str:
    return hmac.new(SALT, valor.lower().encode(), hashlib.sha256).hexdigest()[:16]

def transformar():
    """Silver: padroniza, deduplica, valida e protege dados pessoais."""
    SILVER.mkdir(); QUAR.mkdir()
    cli = pd.read_csv(BRONZE / "clientes.csv")
    cli["hash_email"] = cli["email"].map(pseudonimizar)
    cli = cli.drop(columns=["nome", "email"])
    ped = pd.read_csv(BRONZE / "pedidos.csv")
    total = len(ped)
    ped["status"] = ped["status"].str.strip().str.lower()
    ped = ped.drop_duplicates("id_pedido")
    dup = total - len(ped)
    regras = {"cliente_inexistente": ~ped["id_cliente"].isin(cli["id_cliente"]),
              "valor_invalido": ~(ped["valor"] > 0)}
    ruim = pd.Series(False, index=ped.index)
    for nome, falha in regras.items():
        log.warning("qualidade %-20s %d registro(s)", nome, falha.sum())
        ruim |= falha
    ped[ruim].to_csv(QUAR / "pedidos.csv", index=False)
    ok = ped[~ruim]
    log.info("silver pedidos: %d lidos, %d duplicados, %d quarentena, %d válidos",
             total, dup, ruim.sum(), len(ok))
    assert total == dup + ruim.sum() + len(ok), "reconciliação falhou"
    if ruim.mean() > 0.05:
        raise RuntimeError("Mais de 5% de rejeição: publicação bloqueada")
    cli.to_csv(SILVER / "clientes.csv", index=False)
    ok.to_csv(SILVER / "pedidos.csv", index=False)
    for n in ("marketing", "logistica"):
        shutil.copy(BRONZE / f"{n}.csv", SILVER / f"{n}.csv")

def carregar():
    """Gold: modelo analítico calculado em SQL."""
    GOLD.mkdir()
    with sqlite3.connect(GOLD / "dw.db") as con:
        for f in SILVER.glob("*.csv"):
            pd.read_csv(f).to_sql(f.stem, con, index=False)
        con.executescript((Path(__file__).parent / "sql" / "gold.sql").read_text())
        kpi = pd.read_sql("SELECT * FROM kpi_canal ORDER BY receita DESC", con)
    log.info("gold kpi_canal:\n%s", kpi.to_string(index=False))

if __name__ == "__main__":
    shutil.rmtree(BASE, ignore_errors=True)   # reexecução gera o mesmo resultado
    gerar_fontes(); extrair(); transformar(); carregar()
    log.info("pipeline concluído com sucesso")
