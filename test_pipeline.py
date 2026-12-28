import sqlite3
import pandas as pd
import pipeline as p

def test_pipeline():
    p.shutil.rmtree(p.BASE, ignore_errors=True)
    p.gerar_fontes(); p.extrair(); p.transformar(); p.carregar()
    ped = pd.read_csv(p.SILVER / "pedidos.csv")
    assert ped["id_pedido"].is_unique and (ped["valor"] > 0).all()
    assert "email" not in pd.read_csv(p.SILVER / "clientes.csv").columns
    with sqlite3.connect(p.GOLD / "dw.db") as con:
        total = con.execute("SELECT SUM(receita) FROM kpi_canal").fetchone()[0]
    esperado = ped.loc[ped["status"] == "pago", "valor"].sum()
    assert abs(total - esperado) < 0.05
