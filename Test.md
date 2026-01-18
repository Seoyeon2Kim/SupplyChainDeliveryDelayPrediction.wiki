# 3-4. Data Engineering Workflow & Pipeline Architecture

## 슬라이드 3: Data Engineering Workflow (신규 슬라이드)

### **슬라이드 제목**: Data Engineering Workflow: End-to-End Pipeline

---

### **Slide Content**

#### **1️⃣ Data Sources**
```
┌─────────────────────────────────────┐
│  DataCo CSV                         │ 180K rows, 53 features
│  (E-commerce Orders)                │ 2015-2018
└──────────────────┬──────────────────┘
                   │
┌─────────────────────────────────────┐
│  SCMS CSV                           │ 10K+ rows, 33 features
│  (Healthcare Supply Chain)          │ 2006-2017
└──────────────────┬──────────────────┘
```

#### **2️⃣ Data Ingestion & ETL Pipeline (Orchestrated by Airflow)**

```
┌─────────────────┐
│  Raw CSV Files  │
└────────┬────────┘
         │
         ▼
    ┌─────────────────────┐
    │  Read & Validate    │  ← Airflow Task 1
    │  (Check integrity)  │
    └────────┬────────────┘
             │
             ▼
    ┌─────────────────────┐
    │  Data Cleaning      │  ← Airflow Task 2
    │  • Handle missing   │    - Remove nulls
    │  • Fix data types   │    - Parse dates
    │  • Standardize      │    - Normalize strings
    └────────┬────────────┘
             │
             ▼
    ┌─────────────────────┐
    │  Feature Eng.       │  ← Airflow Task 3
    │  (9 features)       │    - lead_time_days
    │                     │    - customer_delay_history
    │                     │    - route_delay_rate
    │                     │    - ship_mode_risk
    │                     │    - (+ 5 more from SCMS)
    └────────┬────────────┘
             │
             ▼
    ┌─────────────────────┐
    │  Data Merge         │  ← Airflow Task 4
    │  (DataCo + SCMS)    │    - Join via Country/City
    │  180K × 65 features │    - Validate join
    └────────┬────────────┘
```

#### **3️⃣ Feature Storage**
```
             ▼
    ┌──────────────────────────┐
    │  Feature Repository      │  Processed Data
    │  (CSV / Parquet)         │  180K rows × 65 features
    └────────┬─────────────────┘
```

#### **4️⃣ ML Pipeline (Model Training)**

```
             ▼
    ┌─────────────────────┐
    │  Train/Test Split   │  ← Task 5 (Python)
    │  (Time-based CV)    │    - 70% train, 30% test
    │                     │    - Temporal order preserved
    └────────┬────────────┘
             │
             ▼
    ┌─────────────────────┐
    │  Model Training     │  ← Task 6 (Python + XGBoost)
    │  • Random Forest    │    - Hyperparameter tuning
    │  • XGBoost          │    - Cross-validation
    │  • Feature scaling  │
    └────────┬────────────┘
             │
             ▼
    ┌─────────────────────┐
    │  Model Evaluation   │  ← Task 7 (Python)
    │  • ROC AUC: 0.9789  │    - Metrics: Accuracy, Precision,
    │  • Accuracy: 97.89% │      Recall, F1, ROC-AUC
    │  • Temporal robust  │    - Feature importance (SHAP)
    └────────┬────────────┘
             │
             ▼
    ┌─────────────────────┐
    │  Best Model Save    │  ← Task 8 (Pickle/Joblib)
    │  (Production Ready) │    - xgboost_delay_model.pkl
    └─────────────────────┘
```

---

### **Airflow DAG Structure**

**Where Airflow Fits In:**
- **Orchestrator**: Manages task dependencies & scheduling
- **Scheduler**: Runs pipeline daily/weekly/on-demand
- **Monitoring**: Tracks task failures, retries, execution time
- **Logging**: Detailed logs for debugging

**Example DAG Definition:**
```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}

with DAG(
    dag_id='supply_chain_delay_prediction',
    start_date=datetime(2024, 1, 1),
    schedule='@daily',  # Run daily
    default_args=default_args
) as dag:
    
    task_1 = PythonOperator(task_id='read_validate', python_callable=read_csv)
    task_2 = PythonOperator(task_id='clean_data', python_callable=clean_data)
    task_3 = PythonOperator(task_id='feature_eng', python_callable=engineer_features)
    task_4 = PythonOperator(task_id='merge_data', python_callable=merge_datasets)
    task_5 = PythonOperator(task_id='train_test_split', python_callable=split_data)
    task_6 = PythonOperator(task_id='train_model', python_callable=train_xgboost)
    task_7 = PythonOperator(task_id='evaluate_model', python_callable=evaluate)
    task_8 = PythonOperator(task_id='save_model', python_callable=save_model)
    
    # Define dependencies
    task_1 >> task_2 >> task_3 >> task_4 >> task_5 >> task_6 >> task_7 >> task_8
```

**For more details, see GitHub Wiki:**
🔗 https://github.com/Salorodriguezd/WS25-DE6/wiki/2.-Airflow-DAG

---

### **Key Features of This Workflow**

| Feature | Benefit |
|---------|---------|
| **Automated Scheduling** | Pipeline runs automatically without manual intervention |
| **Dependency Management** | Tasks execute in correct sequence (no race conditions) |
| **Error Handling** | Automatic retries on failure, clear error logs |
| **Monitoring** | Real-time dashboard in Airflow UI shows execution status |
| **Reproducibility** | Same data → Same results → Production-ready |
| **Scalability** | Can handle 180K rows + feature engineering efficiently |

---

---

## 슬라이드 4: Pipeline Architecture (신규 슬라이드)

### **슬라이드 제목**: Pipeline Architecture & Technology Stack

---

### **Architecture Diagram**

```
╔════════════════════════════════════════════════════════════════════╗
║                    MULTI-SOURCE DELAY PREDICTION PIPELINE          ║
╚════════════════════════════════════════════════════════════════════╝

┌─────────────────────────────────────────────────────────────────────┐
│  LAYER 1: DATA INGESTION                                             │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ┌──────────────┐         ┌──────────────┐                         │
│  │ DataCo CSV   │         │  SCMS CSV    │                         │
│  │ (180K rows)  │         │ (10K+ rows)  │                         │
│  └──────┬───────┘         └──────┬───────┘                         │
│         │                        │                                  │
│         └────────────┬───────────┘                                 │
│                      │                                              │
│  [Python - Pandas]   ▼                                              │
│  └─────────────────────────────────────────────────────────────────┘
│
├─────────────────────────────────────────────────────────────────────┐
│  LAYER 2: DATA PROCESSING (ETL)                                     │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ┌──────────────┐  ┌─────────────┐  ┌──────────────────────────┐  │
│  │   Cleaning   │  │ Validation  │  │  Feature Engineering    │  │
│  │              │  │             │  │  • lead_time_days       │  │
│  │ • Nulls      │  │ • Schema    │  │  • customer_delay_hist  │  │
│  │ • Outliers   │  │ • Data type │  │  • route_delay_rate     │  │
│  │ • Duplicates │  │ • Ranges    │  │  • ship_mode_risk       │  │
│  └──────┬───────┘  └──────┬──────┘  │  • (+ 5 SCMS features)  │  │
│         │                 │         └──────────┬───────────────┘  │
│         └─────────────────┼──────────────────────┘                │
│                           │                                        │
│                    [Python - Pandas, NumPy]                        │
│  └────────────────────────▼────────────────────────────────────────┘
│
├─────────────────────────────────────────────────────────────────────┐
│  LAYER 3: DATA INTEGRATION & STORAGE                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│         ┌──────────────────────────────────┐                        │
│         │   Merged Dataset                 │                        │
│         │   • 180K rows × 65 features      │                        │
│         │   • DataCo (53) + SCMS-derived   │                        │
│         │     (12) + engineered features   │                        │
│         │                                  │                        │
│         │  [Storage: Parquet/CSV]          │                        │
│         └──────────────────┬───────────────┘                        │
│                            │                                        │
│  └────────────────────────▼────────────────────────────────────────┘
│
├─────────────────────────────────────────────────────────────────────┐
│  LAYER 4: ML PIPELINE (MODEL TRAINING)                              │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ┌────────────────┐  ┌──────────────┐  ┌──────────────────────┐   │
│  │ Train/Test     │  │ Preprocessing│  │ Model Training       │   │
│  │ Split          │  │              │  │                      │   │
│  │                │  │ • Scaling    │  │ • Random Forest      │   │
│  │ • 70/30 split  │  │ • Encoding   │  │ • XGBoost (Best)     │   │
│  │ • Temporal     │  │ • Selection  │  │ • Hyperparameter     │   │
│  │   order        │  │              │  │   Tuning (GridSearch)│   │
│  └────────┬───────┘  └──────┬───────┘  └──────────┬───────────┘   │
│           │                 │                     │                 │
│           └─────────────────┼─────────────────────┘                │
│                             │                                       │
│                    [Python - scikit-learn, XGBoost]                │
│  └─────────────────────────▼──────────────────────────────────────┘
│
├─────────────────────────────────────────────────────────────────────┐
│  LAYER 5: MODEL EVALUATION & VALIDATION                             │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────────────────────┐   │
│  │ Performance │  │ Robustness  │  │ Feature Importance       │   │
│  │ Metrics     │  │ Testing     │  │                          │   │
│  │             │  │             │  │ • SHAP Analysis          │   │
│  │ • ROC AUC   │  │ • Time-based │  │ • Feature rank          │   │
│  │   0.9789 ✓  │  │   validation │  │ • Contribution to       │   │
│  │ • Accuracy  │  │ • Temporal   │  │   prediction             │   │
│  │   97.89%    │  │   generalize │  │                         │   │
│  │ • Precision │  │             │  │  [See RQ3 Results]      │   │
│  │ • Recall    │  │             │  │                         │   │
│  │ • F1-Score  │  │             │  │                         │   │
│  └──────┬──────┘  └──────┬──────┘  └────────────┬────────────┘   │
│         │                │                      │                  │
│         └────────────────┼──────────────────────┘                 │
│                          │                                         │
│  └──────────────────────▼────────────────────────────────────────┘
│
├─────────────────────────────────────────────────────────────────────┐
│  LAYER 6: MODEL DEPLOYMENT & SERVING                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ┌──────────────────────────────┐                                   │
│  │  Production Model Artifact   │                                   │
│  │                              │                                   │
│  │  • xgboost_delay_model.pkl  │  [Pickle/Joblib Format]          │
│  │  • Model metadata            │                                   │
│  │  • Feature scaler            │                                   │
│  │  • Preprocessing pipeline    │                                   │
│  │                              │                                   │
│  │  Ready for:                  │                                   │
│  │  ✓ Batch predictions         │                                   │
│  │  ✓ Real-time API serving     │                                   │
│  │  ✓ Monitoring in production  │                                   │
│  └──────────────────────────────┘                                   │
│                                                                      │
│  └─────────────────────────────────────────────────────────────────┘
│
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│  ORCHESTRATION LAYER: Apache Airflow                                 │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  • Task Scheduling: Daily execution                                 │
│  • Dependency Management: Tasks run in sequence                     │
│  • Error Handling: Retries on failure                               │
│  • Monitoring: Real-time dashboard & alerts                         │
│  • Logging: Detailed execution logs                                 │
│                                                                      │
│  🔗 Wiki: https://github.com/Salorodriguezd/WS25-DE6/wiki/...     │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

---

### **Technology Stack**

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Orchestration** | Apache Airflow | Schedule & monitor DAG execution |
| **Data Processing** | Python 3.9+ | Core programming language |
| **Data Manipulation** | Pandas, NumPy | ETL, feature engineering |
| **ML Framework** | scikit-learn | Preprocessing, model evaluation |
| **Model Training** | XGBoost | Gradient boosting classifier |
| **Model Interpretation** | SHAP | Feature importance analysis |
| **Data Storage** | CSV, Parquet | Intermediate & final data |
| **Model Storage** | Pickle/Joblib | Serialized model artifacts |
| **Scheduling** | cron (Linux) | Automated execution timing |
| **Version Control** | Git, GitHub | Code & experiment tracking |

---

### **Data Flow Summary**

```
DataCo + SCMS (Raw)
        ↓
    [LAYER 1: INGEST]
        ↓
    [LAYER 2: PROCESS] - Clean, Engineer, Merge
        ↓
    [LAYER 3: STORE] - 180K × 65 features
        ↓
    [LAYER 4: TRAIN] - XGBoost with hyperparameter tuning
        ↓
    [LAYER 5: EVALUATE] - ROC AUC 0.9789, Temporal robust
        ↓
    [LAYER 6: DEPLOY] - Production model ready
        ↓
    [ORCHESTRATED BY AIRFLOW]
        ↓
    Predictions for Supply Chain Delays ✓
```

---

### **Key Architectural Decisions**

| Decision | Rationale |
|----------|-----------|
| **XGBoost vs Random Forest** | Better ROC AUC (0.9789), treats delay prediction as risk-ranking |
| **Time-based CV** | Ensures temporal generalization (test on future data) |
| **12 SCMS-derived features** | Adds route-level logistics complexity to e-commerce data |
| **Airflow Orchestration** | Enables reproducible, automated, monitored pipelines |
| **Pickle serialization** | Fast model loading for inference, production-ready |

---

### **For Presentation**

**Visual Recommendation:** Use the **6-layer architecture diagram** as your main slide visual. Break it into two sub-slides if space is limited:

- **Slide 4A**: Layers 1-3 (Data Ingestion → Storage)
- **Slide 4B**: Layers 4-6 (ML Training → Deployment)

---

---

## 슬라이드 5: Methodology (신규 슬라이드)

### **슬라이드 제목**: Methodology: Data Preprocessing & Feature Engineering

---

### **Data Preprocessing Pipeline**

**Step 1: Data Loading & Validation**
```
Input: DataCo.csv (180K rows × 53 cols) + SCMS.csv (10K rows × 33 cols)

Actions:
✓ Check file integrity & encoding (UTF-8)
✓ Validate column names & data types
✓ Check for missing values per column
✓ Identify duplicates and outliers
```

**Step 2: Handling Missing Values**
```
Strategy:
┌──────────────────────────────────────────────┐
│ Column Type          │ Action                │
├──────────────────────────────────────────────┤
│ Categorical (>10%)   │ Fill with "Unknown"   │
│ Categorical (<10%)   │ Drop rows             │
│ Numerical (>20%)     │ Impute with median    │
│ Numerical (<20%)     │ Forward fill          │
│ Temporal dates       │ Interpolate          │
└──────────────────────────────────────────────┘

SCMS dates ("Date Not Captured") → Exclude from time-based features
```

**Step 3: Data Type Standardization**
```
✓ Convert date strings → datetime objects
✓ Parse currency (remove $, convert to float)
✓ Standardize category names (strip whitespace)
✓ Convert target variable Late_delivery_risk → int (0/1)
```

**Step 4: Outlier Detection & Treatment**
```
Method: IQR (Interquartile Range) for numerical features

for each numeric column:
    Q1 = 25th percentile
    Q3 = 75th percentile
    IQR = Q3 - Q1
    
    if value < (Q1 - 1.5×IQR) or value > (Q3 + 1.5×IQR):
        mark as outlier
        action: cap at Q1-1.5×IQR or Q3+1.5×IQR
```

---

### **Feature Engineering (9 Engineered Features)**

| # | Feature Name | Source | Type | Calculation | Business Logic |
|---|---|---|---|---|---|
| 1 | `lead_time_days` | DataCo | Temporal | order_date → shipping_date | Time between order & shipment |
| 2 | `customer_delay_history` | DataCo | Historical | % of previous late deliveries for customer | Customer-specific delay pattern |
| 3 | `product_delay_rate` | DataCo | Product-level | % of late deliveries per product category | Product category risk |
| 4 | `ship_mode_risk` | DataCo | Categorical | Late-delivery % per shipping mode (First Class, Standard, etc.) | Shipping mode reliability |
| 5 | `route_delay_rate_90d` | SCMS | Historical | % of delays on same route (90-day window) | Recent route performance |
| 6 | `avg_transit_time_days` | SCMS | Temporal | Mean transit days on similar routes | Typical route duration |
| 7 | `avg_freight_cost` | SCMS | Cost | Average freight cost per route | Route cost indicator |
| 8 | `avg_weight` | SCMS | Weight | Average shipment weight per route | Handling complexity |
| 9 | `n_shipments` | SCMS | Volume | Count of historical shipments per route | Route traffic volume |

---

### **Feature Engineering: Detailed Example**

**Example: `customer_delay_history`**
```python
# Calculate for each customer
customer_delay = dataco.groupby('Customer Id').apply(lambda x: {
    'total_orders': len(x),
    'late_orders': (x['Late_delivery_risk'] == 1).sum(),
    'delay_rate': (x['Late_delivery_risk'] == 1).sum() / len(x)
})

# Add back to original dataset
dataco['customer_delay_history'] = dataco['Customer Id'].map(
    lambda c: customer_delay[c]['delay_rate']
)

# Handle new customers (not in training data)
dataco['customer_delay_history'].fillna(dataco['customer_delay_history'].median(), inplace=True)
```

---

### **Data Integration: DataCo + SCMS**

```
Step 1: SCMS Route Statistics
┌─────────────────────────────────────────────┐
│ Group SCMS by (Origin, Destination, Country)│
│ Calculate: avg_transit_time, delay_rate,    │
│           avg_freight_cost, avg_weight,     │
│           n_shipments                       │
└─────────────────────────────────────────────┘
                    ↓
Step 2: Join to DataCo
┌─────────────────────────────────────────────┐
│ LEFT JOIN DataCo with SCMS_stats on Country │
│ Result: Each DataCo order gets enriched     │
│         with SCMS logistics features        │
└─────────────────────────────────────────────┘
                    ↓
Step 3: Final Merged Dataset
┌─────────────────────────────────────────────┐
│ 180K rows × 65 features                     │
│ (53 DataCo + 12 SCMS-derived)               │
│ Ready for model training                    │
└─────────────────────────────────────────────┘
```

---

### **Train/Test Split Strategy**

**Temporal Cross-Validation (Not Random Split)**

```
Why NOT random split?
  ❌ Random split = leaks future information into past
  ❌ Model trains on future events, tests on past
  ❌ Unrealistic for real-world deployment

Why temporal CV?
  ✅ Train on past, test on future
  ✅ Mimics real deployment scenario
  ✅ Ensures temporal robustness
  ✅ Prevents data leakage

Implementation:
┌─────────────────────────────────────────────┐
│ Sort all data by order_date                 │
│                                              │
│ Split point: 70% historical, 30% recent    │
│                                              │
│ Train (2015-2017): ████████████████████     │
│ Test (2017-2018):  ██████                  │
│                                              │
│ Result: Temporal order preserved ✓          │
└─────────────────────────────────────────────┘
```

---

### **Model Training & Hyperparameter Tuning**

**Algorithms Compared:**
1. **Random Forest**: 97.44% accuracy
2. **XGBoost**: 97.89% accuracy ← **SELECTED**
3. (Others evaluated)

**XGBoost Hyperparameter Grid:**
```python
param_grid = {
    'n_estimators': [100, 200, 500],
    'max_depth': [5, 7, 10],
    'learning_rate': [0.01, 0.05, 0.1],
    'subsample': [0.7, 0.9, 1.0],
    'colsample_bytree': [0.7, 0.9, 1.0]
}

# GridSearchCV with 5-fold cross-validation
best_model = GridSearchCV(
    XGBClassifier(),
    param_grid,
    cv=5,
    scoring='roc_auc',
    n_jobs=-1
)
```

---

### **Model Evaluation Metrics**

```
Metrics Used:
┌────────────────────────────────────────────┐
│ Accuracy (Overall correctness)             │
│ Precision (Of predicted positives, % real) │
│ Recall (Of actual positives, % found)      │
│ F1-Score (Balance precision & recall)      │
│ ROC-AUC (Discrimination ability)           │
└────────────────────────────────────────────┘

XGBoost Results:
• Accuracy:  97.89% ✓
• Precision: 96.35%
• Recall:    99.93%
• F1-Score:  97.98%
• ROC-AUC:   0.9789 ✓
```

---

### **Temporal Robustness Testing**

(See RQ1, Table 2 in presentation - Multiple cutoff dates tested)

```
Cutoff Dates Evaluated:
26.03.2016: Accuracy 97.43%, ROC-AUC 0.9718
24.08.2016: Accuracy 97.36%, ROC-AUC 0.9708
21.01.2017: Accuracy 97.11%, ROC-AUC 0.9674
20.06.2017: Accuracy 97.50%, ROC-AUC 0.9679

Finding: ✓ Performance stable across time periods
         → Model not overfitted to specific time window
         → Temporal generalization achieved
```

---

### **Feature Importance & Interpretation**

(See RQ3, Figures 4-6 in presentation)

**Top 5 Most Important Features:**
1. Days for shipment (scheduled): 33.57%
2. Days for shipping (real): 28.13%
3. Ship mode risk: 14.99%
4. Lead time days: 10.93%
5. Route delay rate: 8.87%

**Interpretation:**
- **Temporal features dominate** → Timing is critical for delay prediction
- **Customer/product features minimal** → Operational factors more important
- **Route logistics important** → Multi-source data adds value

---

### **For Presentation**

Recommended flow:
1. **Data Preprocessing** (1 slide or combined with Methodology)
2. **Feature Engineering** (Show table + 1-2 examples)
3. **Train/Test Strategy** (Visual: temporal split diagram)
4. **Model Training** (Algorithm comparison + hyperparameters)
5. **Evaluation Metrics** (Reference RQ1, RQ3 results slides)