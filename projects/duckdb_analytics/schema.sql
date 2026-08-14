CREATE TABLE IF NOT EXISTS electric_vehicles (
    vin_1_10 VARCHAR NOT NULL
        CHECK (length(vin_1_10) BETWEEN 1 AND 10),
    county VARCHAR NOT NULL,
    city VARCHAR NOT NULL,
    state VARCHAR NOT NULL
        CHECK (length(state) = 2),
    postal_code VARCHAR NOT NULL
        CHECK (regexp_full_match(postal_code, '[0-9]{5}')),
    model_year SMALLINT NOT NULL
        CHECK (model_year BETWEEN 1900 AND 2100),
    make VARCHAR NOT NULL,
    model VARCHAR,
    electric_vehicle_type VARCHAR NOT NULL,
    cafv_eligibility VARCHAR NOT NULL,
    electric_range INTEGER NOT NULL
        CHECK (electric_range >= 0),
    base_msrp INTEGER NOT NULL
        CHECK (base_msrp >= 0),
    legislative_district SMALLINT
        CHECK (
            legislative_district IS NULL
            OR legislative_district BETWEEN 1 AND 99
        ),
    dol_vehicle_id BIGINT PRIMARY KEY,
    vehicle_location VARCHAR,
    electric_utility VARCHAR,
    census_tract_2020 VARCHAR
        CHECK (
            census_tract_2020 IS NULL
            OR regexp_full_match(census_tract_2020, '[0-9]{11}')
        )
);

CREATE INDEX IF NOT EXISTS electric_vehicles_city_idx
    ON electric_vehicles (city);

CREATE INDEX IF NOT EXISTS electric_vehicles_make_model_idx
    ON electric_vehicles (make, model);

CREATE INDEX IF NOT EXISTS electric_vehicles_postal_code_idx
    ON electric_vehicles (postal_code);

CREATE INDEX IF NOT EXISTS electric_vehicles_model_year_idx
    ON electric_vehicles (model_year);
