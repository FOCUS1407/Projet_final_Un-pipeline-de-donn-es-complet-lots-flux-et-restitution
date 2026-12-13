
-- =====================================================
-- 1. Table des mesures météorologiques
-- =====================================================

CREATE TABLE IF NOT EXISTS weather_measurements (
    city VARCHAR(100) NOT NULL,
    measured_at TIMESTAMPTZ NOT NULL,

    temperature_2m DOUBLE PRECISION,
    relative_humidity_2m DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    wind_speed_10m DOUBLE PRECISION,
    pressure_msl DOUBLE PRECISION,

    PRIMARY KEY (city, measured_at),

    CHECK (
        relative_humidity_2m IS NULL
        OR relative_humidity_2m BETWEEN 0 AND 100
    ),
    CHECK (
        precipitation IS NULL
        OR precipitation >= 0
    ),
    CHECK (
        wind_speed_10m IS NULL
        OR wind_speed_10m >= 0
    ),
    CHECK (
        pressure_msl IS NULL
        OR pressure_msl > 0
    )
);


-- =====================================================
-- 2. Fonction de calcul SHA-256 des rejets
-- =====================================================

CREATE OR REPLACE FUNCTION weather_rejection_hash(
    payload JSONB,
    reason TEXT
)
RETURNS TEXT
LANGUAGE SQL
IMMUTABLE
STRICT
AS $$
    SELECT encode(
        sha256(
            convert_to(
                payload::text || '|' || reason,
                'UTF8'
            )
        ),
        'hex'
    );
$$;


-- =====================================================
-- 3. Table des mesures météorologiques rejetées
-- =====================================================

CREATE TABLE IF NOT EXISTS weather_rejections (
    id BIGSERIAL PRIMARY KEY,
    raw_measurement JSONB NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    rejection_hash TEXT GENERATED ALWAYS AS (
        weather_rejection_hash(
            raw_measurement,
            rejection_reason
        )
    ) STORED UNIQUE
);


-- =====================================================
-- 4. Table de suivi de la progression du batch
-- =====================================================

CREATE TABLE IF NOT EXISTS weather_batch_state (
    city VARCHAR(100) PRIMARY KEY,
    last_measured_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
