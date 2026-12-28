CREATE TABLE fato_vendas AS
SELECT p.id_pedido, p.id_cliente, p.data, p.canal, c.uf, p.valor, l.dias_entrega
FROM pedidos p
JOIN clientes c USING (id_cliente)
LEFT JOIN logistica l USING (id_pedido)
WHERE p.status = 'pago';

CREATE TABLE kpi_canal AS
WITH v AS (SELECT canal, COUNT(*) AS pedidos, SUM(valor) AS receita,
                  AVG(dias_entrega) AS prazo FROM fato_vendas GROUP BY canal),
     m AS (SELECT canal, SUM(custo) AS custo FROM marketing GROUP BY canal)
SELECT v.canal, v.pedidos, ROUND(v.receita, 2) AS receita,
       ROUND(m.custo, 2) AS custo_mkt,
       ROUND(v.receita / m.custo, 2) AS roas,
       ROUND(v.prazo, 1) AS prazo_medio_dias
FROM v JOIN m USING (canal);
