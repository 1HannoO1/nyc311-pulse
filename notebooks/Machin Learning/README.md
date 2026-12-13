# NYC 311 Service Requests (2025): Predicting Complaint Resolution Speed

Big Data Analytics Final Project, Phase 4 (Advanced Analytics): **Machine Learning with PySpark MLlib**.

We build and compare classification models that predict, at the moment a complaint is filed, whether it will be resolved **fast (within 6 hours)** or **slow (more than 6 hours)**.

---

## Table of Contents
1. [Problem Definition](#1-problem-definition)
2. [Dataset](#2-dataset)
3. [Pipeline Overview](#3-pipeline-overview)
4. [Label Definition](#4-label-definition)
5. [Feature Engineering and Preprocessing](#5-feature-engineering-and-preprocessing)
6. [Models and Results](#6-models-and-results)
7. [Feature Importance](#7-feature-importance)
8. [Limitations](#8-limitations)
9. [Repository Structure](#9-repository-structure)
10. [Setup and Reproduction](#10-setup-and-reproduction)
11. [Team](#11-team)

---

## 1. Problem Definition

NYC 311 receives millions of non-emergency complaints every year. Some are resolved within hours, others take weeks. Knowing early which complaints are likely to be slow lets agencies prioritise, allocate staff, and set realistic expectations for citizens.

**ML task:** binary classification.
- **Input:** information available when a complaint is created (agency, complaint type, descriptor, location type, borough, community board, channel, coordinates, hour, day of week).
- **Output:** `1` (slow, more than 6 hours) or `0` (fast, 6 hours or less).

## 2. Dataset

- **Name:** NYC 311 Service Requests, year 2025 (cleaned version prepared by our team).
- **Original source:** NYC Open Data, *311 Service Requests from 2010 to Present*: <https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9>
- **Size:** 3,655,759 records, 24 columns, stored as Parquet partitioned by `year` / `month`.
- **Domain subsets:** six topic-specific Parquet files (vehicle, taxi, bridge/highway, parks, graffiti, derelict vehicles). All their `unique_key` values exist in the main dataset, so they are subsets rather than new data. The ML models use the main dataset.

> The data files are not included in this repository because of their size.

## 3. Pipeline Overview

```
Parquet (3.66M rows)
   -> resolution time + label (6 h threshold)
   -> time-based split (train: months 1-10, test: months 11-12)
   -> feature engineering (time features, missing values, top-30 categories)
   -> Spark ML Pipeline (StringIndexer -> OneHotEncoder -> Imputer -> VectorAssembler)
   -> models (Logistic Regression, Random Forest, ...)
   -> evaluation (Accuracy, Precision, Recall, F1, AUC, confusion matrix)
```

## 4. Label Definition

- `resolution_hours = (closed_date - created_date) / 3600`
- 55,148 records (1.5%) without `closed_date` were removed because they have no label (3,600,611 records remain).
- **Time-based split first, threshold second**, to avoid leakage: the threshold was chosen from the **training set only**.

| Candidate threshold (h) | % slow in train |
|---|---|
| 2 | 63.9% |
| 4 | 54.5% |
| **6** | **50.2%** |
| 12 | 44.2% |
| 24 | 36.9% |
| 48 | 29.1% |

**Chosen threshold: 6 hours** (almost perfectly balanced classes and an easy-to-explain meaning).

| Set | Months | Rows | Fast (0) | Slow (1) | % slow |
|---|---|---|---|---|---|
| Train | 1-10 | 2,972,124 | 1,481,430 | 1,490,694 | 50.2% |
| Test | 11-12 | 628,487 | 285,422 | 343,065 | 54.6% |

The majority-class baseline accuracy on the test set is therefore **54.6%**.

## 5. Feature Engineering and Preprocessing

- **Time features** from `created_date`: `created_hour`, `created_dayofweek`, `is_weekend`.
- **Missing categorical values** replaced with `"Unknown"`; missing latitude/longitude imputed with the training-set median.
- **High-cardinality reduction:** `complaint_type`, `descriptor` (941 distinct values) and `location_type` keep their 30 most frequent categories (computed on train only); the rest become `"Other"`.
- **Categorical features (7):** agency, complaint_type, descriptor, borough, open_data_channel_type, location_type, community_board.
- **Numeric features (5):** latitude, longitude, created_hour, created_dayofweek, is_weekend.
- **Spark ML Pipeline** fitted on the training set only: `StringIndexer` -> `OneHotEncoder` -> `Imputer` -> `VectorAssembler`, giving a **207-dimensional** feature vector per complaint.

**Leakage prevention**
- Excluded because they are only known after resolution: `closed_date`, `status`, `resolution_description`, `resolution_action_updated_date`, `resolution_hours`.
- `month` is excluded because train and test months do not overlap.
- Threshold, top-30 categories, indexers and imputer values are all learned from the training set only.

## 6. Models and Results

Positive class = slow (1). All metrics below are on the **test set** (Nov-Dec 2025).

| Model | Accuracy | Precision | Recall | F1 | AUC | Training time (s) |
|---|---|---|---|---|---|---|
| Logistic Regression (`maxIter=20`) | 0.9068 | 0.9340 | 0.8923 | 0.9127 | 0.9489 | 43.7 |
| Random Forest (`numTrees=30`, `maxDepth=10`) | 0.9064 | 0.9199 | 0.9076 | 0.9137 | 0.9370 | 359.3 |
| GBT | _TODO_ | _TODO_ | _TODO_ | _TODO_ | _TODO_ | _TODO_ |
| XGBoost (optional) | _TODO_ | _TODO_ | _TODO_ | _TODO_ | _TODO_ | _TODO_ |

Train-set metrics (to check overfitting):

| Model | Accuracy | F1 | AUC |
|---|---|---|---|
| Logistic Regression | 0.8899 | 0.8864 | 0.9508 |
| Random Forest | 0.8840 | 0.8838 | 0.9343 |

**Confusion matrices (test set, rows = actual, columns = predicted)**

| Logistic Regression | pred fast | pred slow |
|---|---|---|
| actual fast | 263,800 | 21,622 |
| actual slow | 36,940 | 306,125 |

| Random Forest | pred fast | pred slow |
|---|---|---|
| actual fast | 258,302 | 27,120 |
| actual slow | 31,714 | 311,351 |

**Key observations**
- Both models reach about 90.7% test accuracy, roughly 36 points above the 54.6% baseline.
- Train and test metrics are close for both models, so there is no sign of overfitting.
- The models are very close overall. Random Forest misses fewer slow complaints (higher recall), while Logistic Regression has higher precision and AUC and trains about 8 times faster.

## 7. Feature Importance

Random Forest importance, grouped by original column:

| Column | Importance |
|---|---|
| agency | 0.387 |
| location_type | 0.283 |
| complaint_type | 0.166 |
| descriptor | 0.124 |
| open_data_channel_type | 0.025 |
| community_board | 0.008 |
| other columns (borough, coordinates, hour, day, weekend) | < 0.003 each |

Four columns account for about 96% of the total importance. The top single features are `agency = NYPD` (0.261), `location_type = Street/Sidewalk` (0.143) and `agency = HPD` (0.098). Importance reflects contribution to the model's splits, not causality.

## 8. Limitations

- Training covers months 1-10 only and the data spans a single year, so seasonal effects of November-December could not be learned.
- Complaints still open at the end of the period were removed, which may bias the test set.
- The share of slow complaints rises from 50.2% (train) to 54.6% (test), a mild shift over time.
- The model predicts only fast vs slow relative to one threshold; it does not estimate the actual resolution time.
- Models were trained on 2025 data only; agency behaviour may change in other years.


## 10. Setup and Reproduction

**Environment:** Google Colab (Python 3, Java included) or any machine with Java 8/11/17 installed.


**Steps**
1. Upload `nyc311_2025_cleaned-*.zip` to the Colab session (or place the extracted folder `nyc311_2025_cleaned/` next to the notebook).
2. Open the notebook and run all cells in order from the top:
   - install PySpark and extract the data,
   - start the Spark session (`spark.driver.memory = 8g`),
   - build the label, split, features and the preprocessing pipeline,
   - train and evaluate the models.
3. The notebook ends with `spark.stop()`.

Notes
- Run cells in order; later cells depend on `train_prepared` and `test_prepared`.
- Random Forest training takes roughly 6 minutes on free Colab; Logistic Regression under 1 minute.
- All random components use `seed=42`.