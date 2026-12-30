Hi, just wanted to clarify the API input requirements for LangSmith testing. The model serving API accepts 82 input features and returns the churn probability and churn prediction. Account ID, Member ID and As-of Date are excluded as they are identifiers and not model input features.

You can retain these identifiers in your test dataset for tracking and mapping predictions.





Sai, I managed to work around the dependency issue by identifying compatible library versions from Artifactory one by one, resolving their dependent packages, and explicitly pinning all 90 dependencies in the requirements.txt file. It was quite time-consuming, but the dependency compatibility and model prediction validations have passed. I'm currently completing the final API validation and planning to hand it over to QA by EOD.








Sai, please ignore my earlier message regarding the deployment issue. I managed to work around it by identifying compatible library versions from Artifactory one by one, resolving their dependencies and explicitly pinning all 90 packages in the requirements.txt file. It was quite time-consuming, but the deployment and initial API validation have been completed successfully. The API has now been handed over to QA for LangSmith testing.
