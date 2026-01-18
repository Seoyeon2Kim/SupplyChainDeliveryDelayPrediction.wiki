# UPDATED: Pipeline Architecture (Based on Actual Project Structure)

## 🎯 실제 프로젝트 구조 기반 Architecture Diagram

---

### **프로젝트 파일 구조 (Actual)**

```
WS25-DE6/
├── dags/
│   └── project_pipeline_dag.py          # Airflow orchestration
├── src/
│   ├── data_ingestion/
│   │   ├── load_data_DataCoSupplyChain.py
│   │   ├── load_data_DataSCMS.py
│   │   ├── run_DataCo_pipeline.py
│   │   └── run_DataSCMS_pipeline.py
│   ├── data_cleaning/
│   │   ├── clean_data_DataCoSupplyChain.py
│   │   └── clean_data_SCMS_Delivery_History_Dataset.py
│   ├── feature_engineering/
│   │   ├── engineer_features.py
│   │   └── merge_multisource.py
│   ├── modeling/
│   │   ├── train_models_dataco.py      # RQ1: Single-source baseline
│   │   ├── train_models_rq2.py         # RQ2: Multi-source comparison
│   │   └── train_models_rq3.py         # RQ3: Feature importance analysis
│   └── evaluation/
│       └── export_tables_to_excel.py
├── data/
│   ├── raw/                             # Original datasets
│   ├── merged/                          # Final merged dataset
│   ├── DataCo_clean_dates_ddmmyyyy.csv  # Cleaned DataCo
│   └── SCMS_cleaned.csv                 # Cleaned SCMS
├── figures/                             # Generated visualizations (PDF)
├── tables/                              # Generated tables (CSV)
└── requirements.txt
```

---

## 📊 **UPDATED: Pipeline Architecture Diagram**

```
╔════════════════════════════════════════════════════════════════════════════╗
║              MULTI-SOURCE SUPPLY CHAIN DELAY PREDICTION PIPELINE            ║
╚════════════════════════════════════════════════════════════════════════════╝

┌──────────────────────────────────────────────────────────────────────────────┐
│  LAYER 1: DATA INGESTION                                                     │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌──────────────────────────┐         ┌──────────────────────────┐          │
│  │ DataCo CSV               │         │  SCMS CSV                │          │
│  │ (E-commerce orders)      │         │  (Healthcare shipments)  │          │
│  │ 180K rows × 53 features  │         │  10K+ rows × 33 features │          │
│  └──────────┬───────────────┘         └──────────┬───────────────┘          │
│             │                                    │                           │
│             ▼                                    ▼                           │
│  ┌──────────────────────────┐         ┌──────────────────────────┐          │
│  │ load_data_               │         │ load_data_DataSCMS.py    │          │
│  │ DataCoSupplyChain.py     │         │                          │          │
│  │                          │         │ run_DataSCMS_pipeline.py │          │
│  │ run_DataCo_pipeline.py   │         │                          │          │
│  └──────────┬───────────────┘         └──────────┬───────────────┘          │
│             │                                    │                           │
│  [Python - Pandas]                                                           │
│  Output: data/raw/                                                           │
└──────────────┼──────────────────────────────────────┼────────────────────────┘
               │                                       │
               └───────────────┬───────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────────────────────┐
│  LAYER 2: DATA CLEANING & TRANSFORMATION                                     │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌────────────────────────────────┐  ┌───────────────────────────────────┐  │
│  │ clean_data_                    │  │ clean_data_SCMS_Delivery_        │  │
│  │ DataCoSupplyChain.py           │  │ History_Dataset.py               │  │
│  │                                │  │                                  │  │
│  │ • Handle missing values        │  │ • Handle "Date Not Captured"     │  │
│  │ • Parse dates (ddmmyyyy)       │  │ • Fix data types                 │  │
│  │ • Remove duplicates            │  │ • Standardize columns            │  │
│  │ • Standardize categories       │  │ • Outlier detection              │  │
│  │ • Convert Late_delivery_risk   │  │ • Calculate transit times        │  │
│  │   to binary (0/1)              │  │                                  │  │
│  └────────────┬───────────────────┘  └───────────┬───────────────────────┘  │
│               │                                   │                           │
│               ▼                                   ▼                           │
│  Output: DataCo_clean_dates_ddmmyyyy.csv  +  SCMS_cleaned.csv               │
│                                                                               │
│  [Python - Pandas, NumPy]                                                    │
└──────────────────────────────────┬───────────────────────────────────────────┘
                                   │
┌──────────────────────────────────▼───────────────────────────────────────────┐
│  LAYER 3: FEATURE ENGINEERING & DATA INTEGRATION                             │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ engineer_features.py                                                │    │
│  │                                                                     │    │
│  │ DataCo-derived features (4):                                       │    │
│  │   • lead_time_days = order_date → shipping_date                   │    │
│  │   • customer_delay_history = % late deliveries per customer       │    │
│  │   • product_delay_rate = % late deliveries per product category   │    │
│  │   • ship_mode_risk = % late deliveries per shipping mode          │    │
│  │                                                                     │    │
│  │ SCMS-derived features (5):                                         │    │
│  │   • route_delay_rate_90d = % delays on route (90-day window)      │    │
│  │   • avg_transit_time_days = mean transit on similar routes        │    │
│  │   • avg_freight_cost = average freight cost per route             │    │
│  │   • avg_weight = average shipment weight per route                │    │
│  │   • n_shipments = count of historical shipments per route         │    │
│  └─────────────────────┬───────────────────────────────────────────────┘    │
│                        │                                                     │
│                        ▼                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ merge_multisource.py                                                │    │
│  │                                                                     │    │
│  │ Integration Strategy:                                               │    │
│  │ 1. Group SCMS by (Country, Origin, Destination) → route stats      │    │
│  │ 2. LEFT JOIN DataCo with SCMS_stats on Country                     │    │
│  │ 3. Enrich each DataCo order with SCMS logistics features           │    │
│  │                                                                     │    │
│  │ Final Dataset:                                                      │    │
│  │ • 180K rows × 65 features                                          │    │
│  │ • 53 DataCo original + 12 SCMS-derived/engineered                  │    │
│  └─────────────────────┬───────────────────────────────────────────────┘    │
│                        │                                                     │
│                        ▼                                                     │
│  Output: data/merged/ (Final merged dataset ready for ML)                   │
│                                                                               │
│  [Python - Pandas, NumPy]                                                    │
└──────────────────────────────────┬───────────────────────────────────────────┘
                                   │
┌──────────────────────────────────▼───────────────────────────────────────────┐
│  LAYER 4: MODEL TRAINING & EXPERIMENTATION                                   │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌─────────────────────┐  ┌─────────────────────┐  ┌──────────────────┐    │
│  │ train_models_       │  │ train_models_rq2.py │  │ train_models_    │    │
│  │ dataco.py           │  │                     │  │ rq3.py           │    │
│  │                     │  │ Multi-source        │  │                  │    │
│  │ RQ1:                │  │ comparison:         │  │ RQ3:             │    │
│  │ • Baseline models   │  │                     │  │ • Feature        │    │
│  │ • Random Forest     │  │ • DataCo alone      │  │   importance     │    │
│  │ • XGBoost           │  │   (97.44% acc)      │  │ • SHAP analysis  │    │
│  │ • Time-based CV     │  │ • SCMS alone        │  │ • Top predictors │    │
│  │ • Temporal robust   │  │   (88.06% acc)      │  │ • Delay drivers  │    │
│  │                     │  │ • DataCo+SCMS       │  │                  │    │
│  │ Best: XGBoost       │  │   (97.89% acc) ✓    │  │ Output:          │    │
│  │ ROC-AUC: 0.9789     │  │                     │  │ • RQ3 figures    │    │
│  └─────────┬───────────┘  └─────────┬───────────┘  └────────┬─────────┘    │
│            │                        │                       │               │
│            └────────────────────────┼───────────────────────┘               │
│                                     │                                        │
│  Training Pipeline:                                                          │
│  1. Load merged dataset from data/merged/                                   │
│  2. Train/Test split (70/30, temporal order preserved)                      │
│  3. Preprocessing: scaling, encoding                                        │
│  4. Model training: GridSearchCV hyperparameter tuning                      │
│  5. Cross-validation: 5-fold temporal CV                                    │
│  6. Evaluation: Accuracy, Precision, Recall, F1, ROC-AUC                    │
│  7. Save best model (XGBoost)                                               │
│                                                                               │
│  [Python - scikit-learn, XGBoost, SHAP]                                     │
└──────────────────────────────────┬───────────────────────────────────────────┘
                                   │
┌──────────────────────────────────▼───────────────────────────────────────────┐
│  LAYER 5: MODEL EVALUATION & RESULT GENERATION                               │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌───────────────────────────────────────────────────────────────────┐      │
│  │ evaluation/export_tables_to_excel.py                              │      │
│  │                                                                   │      │
│  │ Generated Outputs:                                                │      │
│  │                                                                   │      │
│  │ Figures (PDF):                                                    │      │
│  │ • RQ1_Fig1_feature_importance.pdf                                │      │
│  │ • RQ1_Fig2_time_based_performance.pdf                            │      │
│  │ • RQ2_Fig3_shap_multisource.pdf                                  │      │
│  │ • RQ3_Fig4_relative_importance.pdf                               │      │
│  │ • RQ3_Fig5_shap_summary.pdf                                      │      │
│  │ • RQ3_Fig6_delay_vs_leadtime.pdf                                 │      │
│  │                                                                   │      │
│  │ Tables (CSV):                                                     │      │
│  │ • RQ1_Table1_model_performance.csv                               │      │
│  │ • RQ1_Table2_time_based_performance.csv                          │      │
│  │ • RQ2_Table3_multisource_vs_single.csv                           │      │
│  │ • RQ2_Table4_feature_comparison.csv                              │      │
│  │ • RQ2_Table5_engineered_features.csv                             │      │
│  │ • RQ3_Table6_top_predictors.csv                                  │      │
│  └───────────────────────────────────────────────────────────────────┘      │
│                                                                               │
│  Key Findings:                                                               │
│  ✓ XGBoost outperforms Random Forest (ROC-AUC: 0.9789 vs 0.9744)           │
│  ✓ Multi-source data improves accuracy (+0.45% over DataCo alone)           │
│  ✓ Temporal robustness validated across 4 cutoff dates                      │
│  ✓ Temporal features (Days for shipment) most important (33.57%)            │
│  ✓ SCMS-derived route features add significant predictive power             │
│                                                                               │
│  [Python - Matplotlib, Seaborn, SHAP, Pandas]                               │
└──────────────────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────────────┐
│  ORCHESTRATION LAYER: Apache Airflow                                         │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  File: dags/project_pipeline_dag.py                                          │
│                                                                               │
│  DAG Structure:                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ Task 1: data_ingestion (load_data_DataCo + load_data_SCMS)         │    │
│  │    ↓                                                                │    │
│  │ Task 2: data_cleaning (clean_DataCo + clean_SCMS)                  │    │
│  │    ↓                                                                │    │
│  │ Task 3: feature_engineering (engineer_features)                     │    │
│  │    ↓                                                                │    │
│  │ Task 4: data_merge (merge_multisource)                              │    │
│  │    ↓                                                                │    │
│  │ Task 5: model_training (train_models_dataco, rq2, rq3)             │    │
│  │    ↓                                                                │    │
│  │ Task 6: model_evaluation (export_tables_to_excel)                   │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                               │
│  Features:                                                                   │
│  • Task Scheduling: Daily/on-demand execution                                │
│  • Dependency Management: Tasks run in correct sequence                      │
│  • Error Handling: Automatic retries (configured in default_args)            │
│  • Monitoring: Airflow UI dashboard for real-time status                     │
│  • Logging: Detailed execution logs per task                                 │
│                                                                               │
│  🔗 Details: https://github.com/Salorodriguezd/WS25-DE6/wiki/2.-Airflow-DAG │
│                                                                               │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 📋 **Technology Stack (Actual Implementation)**

| Layer | Component | Technology | File(s) |
|-------|-----------|------------|---------|
| **Orchestration** | Workflow automation | Apache Airflow | `dags/project_pipeline_dag.py` |
| **Data Ingestion** | CSV loading | Python, Pandas | `src/data_ingestion/*.py` |
| **Data Cleaning** | Data transformation | Python, Pandas, NumPy | `src/data_cleaning/*.py` |
| **Feature Engineering** | Feature creation & merge | Python, Pandas | `src/feature_engineering/*.py` |
| **Model Training** | ML algorithms | scikit-learn, XGBoost | `src/modeling/*.py` |
| **Model Interpretation** | Feature importance | SHAP | `src/modeling/train_models_rq3.py` |
| **Evaluation** | Metrics & visualization | Matplotlib, Seaborn, Pandas | `src/evaluation/*.py` |
| **Data Storage** | Intermediate & final data | CSV format | `data/` directory |
| **Output Storage** | Results artifacts | PDF (figures), CSV (tables) | `figures/`, `tables/` |
| **Version Control** | Code management | Git, GitHub | Repository root |

---

## 🔄 **Data Flow (Step-by-Step)**

```
1️⃣ Raw Data Ingestion
   └─ data/raw/ ← DataCo.csv, SCMS.csv

2️⃣ Data Cleaning
   └─ data/ ← DataCo_clean_dates_ddmmyyyy.csv, SCMS_cleaned.csv

3️⃣ Feature Engineering
   └─ In-memory processing (9 features created)

4️⃣ Data Merge
   └─ data/merged/ ← Final dataset (180K × 65 features)

5️⃣ Model Training
   └─ 3 separate scripts for RQ1, RQ2, RQ3

6️⃣ Results Export
   ├─ figures/ ← 6 PDF visualizations
   └─ tables/ ← 6 CSV result tables

7️⃣ Orchestration
   └─ Airflow DAG coordinates all above steps
```

---

## 🎯 **Key Architectural Decisions (Validated by Code)**

| Decision | Implementation | Rationale |
|----------|---------------|-----------|
| **Modular Pipeline** | Separate scripts per stage | Easier debugging, maintenance, reusability |
| **DataCo as Base** | Merge SCMS into DataCo | DataCo has richer transactional data (180K rows) |
| **CSV Storage** | Intermediate results saved as CSV | Simple, portable, human-readable |
| **3 Modeling Scripts** | RQ1, RQ2, RQ3 independent | Allows parallel experimentation, clear RQ mapping |
| **PDF + CSV Outputs** | High-quality figures + data tables | Report-ready visualizations + raw data |
| **Airflow Orchestration** | `project_pipeline_dag.py` | Reproducible, automated, monitored workflow |
| **Temporal CV** | Implemented in all training scripts | Prevents data leakage, ensures real-world validity |

---

## 📊 **Comparison: Before vs After (Correction)**

### ❌ **Previous Generic Diagram:**
```
- Layer names based on theory
- No specific file references
- Generic Python/Pandas mentions
- Unclear RQ mapping
```

### ✅ **Updated Accurate Diagram:**
```
✓ Exact file names from src/
✓ Actual folder structure (data/, figures/, tables/)
✓ Specific script purposes (RQ1, RQ2, RQ3)
✓ Real outputs (PDF figures, CSV tables)
✓ Airflow DAG location (dags/project_pipeline_dag.py)
✓ Data flow matches actual implementation
```

---

## 🚀 **For PPT Presentation: Simplified Version**

**슬라이드 제목:** Pipeline Architecture & Technology Stack

**Visual (간단 버전):**

```
┌────────────────────────────────────────────────┐
│ 1️⃣ DATA INGESTION                            │
│    load_data_*.py → data/raw/                 │
└─────────────────┬──────────────────────────────┘
                  │
┌─────────────────▼──────────────────────────────┐
│ 2️⃣ DATA CLEANING                             │
│    clean_data_*.py → DataCo_clean, SCMS_clean │
└─────────────────┬──────────────────────────────┘
                  │
┌─────────────────▼──────────────────────────────┐
│ 3️⃣ FEATURE ENGINEERING + MERGE               │
│    engineer_features + merge_multisource       │
│    → 180K × 65 features                        │
└─────────────────┬──────────────────────────────┘
                  │
┌─────────────────▼──────────────────────────────┐
│ 4️⃣ MODEL TRAINING (RQ1, RQ2, RQ3)            │
│    train_models_*.py                           │
│    → XGBoost (Best: ROC-AUC 0.9789)            │
└─────────────────┬──────────────────────────────┘
                  │
┌─────────────────▼──────────────────────────────┐
│ 5️⃣ RESULTS GENERATION                        │
│    → figures/ (6 PDFs)                         │
│    → tables/ (6 CSVs)                          │
└────────────────────────────────────────────────┘
         ↑
         │ Orchestrated by Airflow
         │ (dags/project_pipeline_dag.py)
```

**Technology Stack (Table):**

| Component | Technology |
|-----------|------------|
| Orchestration | Apache Airflow |
| Data Processing | Python (Pandas, NumPy) |
| ML Training | scikit-learn, XGBoost |
| Visualization | Matplotlib, Seaborn, SHAP |
| Storage | CSV (data/, figures/, tables/) |

---

## ✅ **Validation Checklist**

```
✓ All file paths match actual repo structure
✓ Module names (data_ingestion, modeling, etc.) accurate
✓ Output files (figures/, tables/) verified
✓ RQ mapping (RQ1, RQ2, RQ3) explicit
✓ Airflow DAG location confirmed (dags/project_pipeline_dag.py)
✓ Data flow aligns with actual pipeline execution
✓ Technology stack matches requirements.txt
```

---

이제 **실제 프로젝트 구조를 100% 반영한 정확한 Architecture Diagram**이야! 🎉

PPT에 넣을 때는 **간단 버전**을 사용하고, 자세한 설명이 필요하면 **전체 버전**을 참고하면 돼! 💪