-- Introduce first-class `products` entity table separated from attached safety policies
-- (`product_policies`), backfill all existing `product_policies` rows cleanly with deterministic
-- friendly names and collision-free lowercase slugs, and enforce the composite foreign key
-- `product_policies (org_id, product_id) -> products (org_id, id)`.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE products (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name TEXT NOT NULL CHECK (btrim(name) <> '' AND char_length(name) <= 200),
    slug TEXT NOT NULL CHECK (slug ~ '^[a-z0-9]+(-[a-z0-9]+)*$' AND octet_length(slug) <= 128),
    description TEXT NOT NULL DEFAULT '' CHECK (char_length(description) <= 4096),
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'archived')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id)
);

CREATE UNIQUE INDEX idx_products_org_lower_slug ON products (org_id, lower(slug));
CREATE INDEX idx_products_org_status ON products (org_id, status);

-- Backfill every existing `product_policies` row into `products` in deterministic `(org_id, product_id)`
-- order, deriving a non-empty friendly name and resolving any per-organization slug collisions with
-- numeric suffixes (`-2`, `-3`, ...) that also avoid colliding with already-inserted slugs.
DO $$
DECLARE
    rec RECORD;
    stripped TEXT;
    derived_name TEXT;
    slug_source TEXT;
    base_slug TEXT;
    candidate_slug TEXT;
    suffix INTEGER;
BEGIN
    FOR rec IN
        SELECT product_id, org_id, created_at, updated_at
        FROM product_policies
        ORDER BY org_id ASC, product_id ASC
    LOOP
        -- Derive a readable, non-empty product display name from `product_id`.
        stripped := regexp_replace(rec.product_id, '^(?:prod|proj)[_-]+', '', 'i');
        IF btrim(regexp_replace(stripped, '[^A-Za-z0-9]+', '', 'g')) = '' THEN
            stripped := rec.product_id;
        END IF;
        derived_name := btrim(regexp_replace(stripped, '[_.-]+', ' ', 'g'));
        derived_name := initcap(derived_name);
        IF btrim(derived_name) = '' THEN
            derived_name := rec.product_id;
        END IF;
        derived_name := left(derived_name, 200);

        -- Derive a valid lowercase hyphenated slug matching `^[a-z0-9]+(-[a-z0-9]+)*$`.
        slug_source := regexp_replace(rec.product_id, '^(?:prod|proj)[_-]+', '', 'i');
        base_slug := btrim(regexp_replace(lower(slug_source), '[^a-z0-9]+', '-', 'g'), '-');
        IF base_slug = '' THEN
            base_slug := btrim(regexp_replace(lower(rec.product_id), '[^a-z0-9]+', '-', 'g'), '-');
        END IF;
        IF base_slug = '' THEN
            base_slug := 'product';
        END IF;
        base_slug := btrim(left(base_slug, 110), '-');
        IF base_slug = '' THEN
            base_slug := 'product';
        END IF;

        candidate_slug := base_slug;
        suffix := 2;
        WHILE EXISTS (
            SELECT 1
            FROM products
            WHERE org_id = rec.org_id
              AND lower(slug) = candidate_slug
        ) LOOP
            candidate_slug := base_slug || '-' || suffix::TEXT;
            suffix := suffix + 1;
        END LOOP;

        INSERT INTO products (
            id,
            org_id,
            name,
            slug,
            description,
            status,
            created_at,
            updated_at
        )
        VALUES (
            rec.product_id,
            rec.org_id,
            derived_name,
            candidate_slug,
            '',
            'active',
            rec.created_at,
            rec.updated_at
        );
    END LOOP;
END $$;

ALTER TABLE product_policies
    ADD CONSTRAINT product_policies_org_id_product_id_fkey
    FOREIGN KEY (org_id, product_id)
    REFERENCES products (org_id, id)
    ON DELETE CASCADE;
