# SparkMatMul

Scala + Apache Spark project for:
- sparse matrix multiplication (`Multiply`)
- covariance computation (`Covariance`)
- block-based covariance optimization (`CovarianceBonus`)

## Project Layout

- `src/main/scala/MatMul.scala` → object `Multiply`
- `src/main/scala/Covariance.scala` → object `Covariance`
- `src/main/scala/Covariance_bonus.scala` → object `CovarianceBonus`
- `M-matrix-small.txt`, `N-matrix-small.txt`, `rating_matrix.txt` → sample inputs
- `examples/` → additional Spark examples

## Prerequisites

- Java 8+ (project compiles with Java target 1.8)
- Maven
- Spark 3.x
- Scala 2.12 (aligned with project dependencies)

## Build

From project root:

```bash
mvn clean package
```

Expected JAR (based on `pom.xml`):
- `target/cse6332-project2-0.1.jar`

## Run (Spark)

Use `spark-submit` from the project root.

### 1) Matrix Multiplication

Input format for `M` and `N` files: `row col value`

```bash
spark-submit \
  --class Multiply \
  --master local[*] \
  target/cse6332-project2-0.1.jar \
  M-matrix-small.txt N-matrix-small.txt output
```

Usage:
- `Multiply <M-file> <N-file> <output-dir>`

### 2) Covariance

Supports either:
- dense row format (space-separated ratings per item), or
- triple format: `item user rating`

```bash
spark-submit \
  --class Covariance \
  --master local[*] \
  target/cse6332-project2-0.1.jar \
  3 rating_matrix.txt output
```

Usage:
- `Covariance <numUsers> <rating_matrix.txt> <outputDir>`

### 3) Covariance (Bonus, Block-Based)

```bash
spark-submit \
  --class CovarianceBonus \
  --master local[*] \
  target/cse6332-project2-0.1.jar \
  3 rating_matrix.txt output_bonus 2
```

Usage:
- `CovarianceBonus <numUsers> <rating_matrix.txt> <outputDir> [blockSize]`

## Output

Spark writes results as a folder containing:
- `_SUCCESS`
- one or more `part-*` files

If output folder already exists, remove it first:

```bash
rm -rf output output_bonus
```

## Upload to GitHub

If your repo is already initialized locally:

```bash
git remote add origin https://github.com/<username>/<repo>.git
git push -u origin main
```
