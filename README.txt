Apart from hyperparameter tuning, there are several basic techniques we can use to improve our churn prediction model. In fact, improving data quality and feature selection can be more effective than hyperparameter tuning.

### 1\. Basic model improvement techniques

| Technique                 | What it means in our project                                                  | Priority |
| ------------------------- | ----------------------------------------------------------------------------- | -------- |
| Feature selection         | Remove irrelevant or redundant features                                       | High     |
| Feature engineering       | Create more meaningful behavioural indicators                                 | High     |
| Missing value handling    | Handle NULL values appropriately rather than blindly replacing them with zero | High     |
| Class imbalance handling  | Improve how the model learns from fewer churn records                         | High     |
| Threshold optimization    | Adjust the classification threshold instead of using the default 0.5          | High     |
| Increase training history | Include more reliable historical snapshots                                    | High     |
| Try different algorithms  | Compare Logistic Regression, Random Forest, XGBoost, etc.                     | High     |
| Feature scaling           | Bring numerical features to comparable scales where appropriate               | Medium   |
| Outlier handling          | Handle extreme contribution, balance and withdrawal values                    | Medium   |
| Cross-validation          | Evaluate model performance across different historical periods                | High     |

### 2\. What can we improve in our current model?

Our initial Logistic Regression results:

ROC-AUC

### 73.1%

Recall

### 86%

Precision

### 13.8%

Top 10% lift

### 2.19x

Our biggest immediate problem is high false positives. The model identifies many actual churn accounts, but it also incorrectly identifies many non-churn accounts as churn.

### Threshold optimization — an easy first improvement

Currently, we use a classification threshold of 0.5.

Classification threshold

### 0.50

Current baseline threshold

Precision: 13.8% | Recall: 86%

Illustrative behaviour. Actual metrics must be calculated from validation scores. Threshold adjustment does not require model retraining or improve ROC-AUC by itself.

### 3\. Recommended execution order for our project

1. Baseline Logistic Regression

Already completed

2. Threshold analysis

Evaluate thresholds such as 0.5, 0.6, 0.7 and 0.8.

3. Feature importance analysis

Identify useful, weak and redundant features.

4. Class imbalance analysis

Compare weighted and unweighted model performance.

5. Additional behavioural features

Integrate AccountEngagementWeb once the data is available and reviewed.

6. Candidate model development

Train alternative ML algorithms.

7. Time-based cross-validation

Evaluate consistency across different periods.

8. Hyperparameter tuning

Optimize the promising candidate models.

My recommendation for today: Start with threshold analysis and feature importance analysis on our existing Logistic Regression model. We can do both without retraining the model, using the saved pipeline and validation dataset.

Keep ADO task 2934826 (Hyperparameter tuning) in To Do for now. These activities can be performed under 2934825 (Develop baseline and candidate models), with results tracked under 2934828.
