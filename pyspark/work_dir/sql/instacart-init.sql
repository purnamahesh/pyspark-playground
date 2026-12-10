-- Schemas only. Tables are created by the Spark JDBC writer in Notebooks/m0.
-- Constraints and indexes are added after the load (M0 step 11), not here:
-- a primary key on products during COPY/JDBC would reject rows before they can be counted,
-- and staging.order_products cannot reference products until that key exists.

CREATE SCHEMA IF NOT EXISTS staging_text;
CREATE SCHEMA IF NOT EXISTS staging;

-- CREATE TABLE staging.aisle (
--     aisle_id SMALLINT PRIMARY KEY,
--     aisle VARCHAR(200) NOT NULL
-- );

-- CREATE TABLE staging.department (
--     department_id SMALLINT PRIMARY KEY,
--     department VARCHAR(200) NOT NULL
-- );

-- CREATE TABLE staging.products (
--     product_id INTEGER,
--     product_name VARCHAR(200) NOT NULL,
--     aisle_id SMALLINT REFERENCES staging.aisle(aisle_id),
--     department_id SMALLINT REFERENCES staging.department(department_id)
-- );

-- CREATE TABLE staging.orders (
--     order_id INTEGER PRIMARY KEY,
--     user_id INTEGER,
--     eval_set VARCHAR(50),
--     order_number INTEGER,
--     order_dow SMALLINT,
--     order_hour_of_day SMALLINT,
--     days_since_prior_order SMALLINT
-- );

-- CREATE TABLE staging.order_products (
--     order_id INTEGER REFERENCES staging.orders(order_id),
--     product_id INTEGER REFERENCES staging.products(product_id),
--     add_to_cart_order INTEGER,
--     reordered SMALLINT,
--     PRIMARY KEY(order_id, product_id)
-- );

-- COPY aisle(id, aisle)
-- FROM '/tmp/InstaCart/aisles.csv'
-- DELIMITER ','
-- CSV HEADER;

-- COPY department(department_id, department) 
-- FROM '/tmp/departments.csv'
-- DELIMITER ','
-- CSV HEADER;