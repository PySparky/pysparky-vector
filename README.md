# 🧮 pyspark-vector

Documentation site: <https://pysparky.github.io/pysparky-vector/>.

A lightweight, Spark-native library for computing **vector similarity and distance** directly in **PySpark DataFrames** — no UDFs, no Pandas overhead.

It lets you perform operations like cosine similarity, Euclidean distance, or dot product directly using Spark SQL column expressions, just like a mini vector database.

---

## 🚀 Features

✅ Native Spark column expressions (`zip_with`, `aggregate`, `transform`)  
✅ Fast — no Python UDFs or Arrow overhead  
✅ Extensible metric registry (`cosine`, `euclidean`, `dot`, `manhattan`)  
✅ Functional API (`vector_distance`) and friendly wrapper (`vector_search`)  
✅ Easy to integrate with DataFrames, SQL, or Dataiku flows  
✅ Fully unit-tested with `pytest`

---

## 📦 Installation

Clone the repo and install in **editable** mode (recommended for development):

```bash
git clone https://github.com/PySparky/pysparky-vector.git
cd pysparky-vector
pip install -e .[dev]
```

### Requirements
- Python ≥ 3.9  
- PySpark ≥ 3.3.0  
- pytest (for development)

---

## 🧱 Project Structure

```
pysparky_vector/
├── core/
│   └── vector_ops.py          # main logic (vector_distance, vector_search)
├── metrics/
│   ├── similarity.py          # cosine, dot
│   ├── distance.py            # euclidean, manhattan
│   └── registry.py            # metric registry
└── tests/
    ├── conftest.py
    ├── test_metrics.py
    └── test_vector_ops.py
```

---

## 🧠 Quick Start

```python
from pyspark.sql import SparkSession
from pysparky_vector import vector_search

spark = SparkSession.builder.appName("VectorDemo").getOrCreate()

data = [
    ("A", [0.1, 0.2, 0.3]),
    ("B", [0.4, 0.5, 0.6]),
    ("C", [0.2, 0.1, 0.0])
]
df = spark.createDataFrame(data, ["id", "vector"])

query = [0.2, 0.1, 0.2]

# Cosine similarity (higher = closer)
df_cos = vector_search(df, query, metric="cosine", top_k=2)
df_cos.show(truncate=False)

# Euclidean distance (lower = closer)
df_euc = vector_search(df, query, metric="euclidean")
df_euc.show(truncate=False)
```

---

## ⚙️ API Overview

Signatures and parameter documentation are generated from the Python source
in the [API reference](https://pysparky.github.io/pysparky-vector/api/).
`vector_distance` accepts a custom Spark expression; `vector_search` chooses
one of the registered metrics by name.

**Supported metrics:**

| Metric | Description | Order |
|---------|--------------|-------|
| `euclidean` | L2 distance | ascending |
| `manhattan` | L1 distance | ascending |
| `cosine` | Cosine similarity | descending |
| `dot` | Inner product | descending |

---

## 🧪 Testing

Run all unit tests:

```bash
pytest -v
```

Example output:
```
tests/test_metrics.py::test_cosine_similarity PASSED
tests/test_vector_ops.py::test_vector_search_registry PASSED
```

To build the package and verify license metadata in both distributions:

```bash
mise install "python@3.11.18" "uv@0.13.10"
mise exec python@3.11.18 uv@0.13.10 -- uv build --out-dir dist
mise exec python@3.11.18 uv@0.13.10 -- python scripts/check_license_consistency.py --dist dist
```

---

## 📘 Development Tips

| Command | Description |
|----------|--------------|
| `pip install -e .[dev]` | Editable install for live code updates |
| `pytest -v` | Run tests |
| `black pysparky_vector` | Format code |
| `isort pysparky_vector` | Sort imports |

To verify import path:
```python
import pysparky_vector
print(pysparky_vector.__file__)
```

---

## 🪶 Example: Add a New Metric

1. Create `pysparky_vector/metrics/my_metric.py`
2. Implement a new Spark expression:
   ```python
   def chebyshev_expr(col_vector, query_array):
       from pyspark.sql import functions as F
       return F.aggregate(
           F.zip_with(col_vector, query_array, lambda x, y: F.abs(x - y)),
           F.lit(0.0),
           lambda acc, x: F.greatest(acc, x)
       )
   ```
3. Register it in `metrics/registry.py`:
   ```python
   from .my_metric import chebyshev_expr
   METRICS["chebyshev"] = {"fn": chebyshev_expr, "desc_order": False}
   ```
4. Use it:
   ```python
   vector_search(df, query, metric="chebyshev").show()
   ```

---

## 🪪 License
Original project code and documentation are available under the MIT License; see
[LICENSE](LICENSE). Third-party material retains its original license; see
[THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

---

## ❤️ Acknowledgements
Inspired by the performance and expressiveness of Spark SQL, this project aims to bring **vector-DB-like semantics** into the **PySpark ecosystem**, making it easier to run large-scale similarity searches without leaving Spark.

## Documentation site development

The site source is in `src/content/docs/`. Its Python API reference is
generated from `pysparky_vector/` during the build.

```sh
mise install
mise run docs:install
mise run docs:check
```
