-- Base OPERACIONAL (OLTP) de una tienda online: la "fuente" que vamos a ingerir.
-- Ojo: sin constraints de negocio a propósito, como muchas fuentes reales.
CREATE SCHEMA tienda;

CREATE TABLE tienda.pedidos (
    id              serial PRIMARY KEY,
    cliente         text,
    producto        text,
    monto           numeric(12, 2),
    estado          text,
    creado_en       timestamptz NOT NULL DEFAULT now(),
    actualizado_en  timestamptz NOT NULL DEFAULT now()
);

-- La app no siempre se acuerda de actualizar actualizado_en: lo garantiza un trigger
CREATE FUNCTION tienda.tocar_actualizado_en() RETURNS trigger AS $$
BEGIN
    NEW.actualizado_en := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER pedidos_actualizado_en
    BEFORE UPDATE ON tienda.pedidos
    FOR EACH ROW EXECUTE FUNCTION tienda.tocar_actualizado_en();

-- 200 pedidos iniciales, repartidos en los últimos 7 días
INSERT INTO tienda.pedidos (cliente, producto, monto, estado, creado_en, actualizado_en)
SELECT
    (ARRAY['Ana', 'Bruno', 'Carla', 'Diego', 'Elena', 'Facundo', 'Gala', 'Hugo'])[1 + (i % 8)],
    (ARRAY['Café', 'Medialuna', 'Tostado', 'Jugo', 'Budín', 'Ensalada'])[1 + (i % 6)],
    round((500 + (i * 37) % 9000)::numeric, 2),
    (ARRAY['nuevo', 'pagado', 'enviado', 'entregado'])[1 + (i % 4)],
    now() - make_interval(mins => (200 - i) * 50),
    now() - make_interval(mins => (200 - i) * 50)
FROM generate_series(1, 200) AS i;
