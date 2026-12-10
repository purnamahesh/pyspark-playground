# PySpark lab

Spark 4.2 standalone, Postgres, and an S3-compatible store (RustFS), used by the projects in [`projects/`](projects/README.md). Generated helpers (`Notebooks/m0`, `Notebooks/m2`) are listed in [`helpers.md`](helpers.md).

## Before the first start

1. Install Docker or Podman.
2. Download the [Instacart dataset](https://www.kaggle.com/datasets/yasserh/instacart-online-grocery-basket-analysis-dataset) and place the CSVs in `pyspark/work_dir/data/InstaCart`.
3. Provide the Spark distribution next to the Dockerfile, as `pyspark/spark-4.2.0-bin-hadoop3.tgz` ([archive](https://archive.apache.org/dist/spark/spark-4.2.0/spark-4.2.0-bin-hadoop3.tgz)). The Dockerfile copies that file. To download it during the image build instead, comment out the `COPY` line and uncomment the `RUN wget` line above it.

## Start

From `pyspark/`:

```bash
docker compose --profile interactive up -d --build
```

`interactive` starts Jupyter as well as the cluster. Without that profile you get the master, worker, both Postgres databases, and RustFS only.

`rustfs-init` runs once on every `up`, then exits. It creates the `raw` bucket and copies `pyspark/work_dir/data/InstaCart/*.csv` to `s3://raw/InstaCart/`. If `s3://raw/.instacart-loaded` already exists, it does nothing. Delete that object (or `pyspark/rustfs-data`) to load the files again. The first start waits on the large `order_products` files.

| Profile | Extra service | When |
|---|---|---|
| `interactive` | JupyterLab | notebooks |
| `debug` | Spark history server | after a job has written event logs |
| `p1m2` (alias `change-sim`) | change simulator | Project 1, milestone 2 |

The simulator keeps writing orders, status changes, tier changes, and erasures to schema `s`. It does not start with the cluster.

```bash
docker compose --profile p1m2 up --build change-sim
```

Pause it by creating `pyspark/work_dir/profiling/PAUSE`. Delete that file to resume. Stop the container with `docker compose --profile p1m2 stop change-sim`.

## Open

| What | URL | Notes |
|---|---|---|
| Spark master | http://localhost:8080 | |
| Spark UI (driver) | http://localhost:4040 | while a Jupyter session is running |
| History server | http://localhost:18080 | `debug` profile |
| JupyterLab | http://localhost:8888 | no token; files are `pyspark/work_dir` |
| RustFS console | http://localhost:9001 | |
| Instacart Postgres | `localhost:5433` | database `instacart` |
| Ops Postgres | `localhost:5434` | database `datalake_ops` |

Inside the Docker network, Spark and the simulator use hostname `instacart` on port **5432**. Port 5433 is only the host mapping.

User and password for Postgres, RustFS, and the S3A settings in the notebooks are `admin` / `admin`. Other settings are in `pyspark/compose.yml`.
