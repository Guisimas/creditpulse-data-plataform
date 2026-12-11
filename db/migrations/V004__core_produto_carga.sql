-- Produtos fixos das três modalidades (FR-018): faixa de taxa mensal e prazo máximo.

INSERT INTO core.produto (produto_id, modalidade, taxa_min_mensal, taxa_max_mensal, prazo_max_meses)
VALUES
    (1, 'consignado', 0.0160, 0.0210, 84),
    (2, 'pessoal',    0.0350, 0.0650, 48),
    (3, 'cartao',     0.0600, 0.1200, 24);
