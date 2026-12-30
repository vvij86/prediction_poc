feature_contract = contracts["dev_feature_contract.json"]
scoring_contract = contracts["dev_scoring_contract.json"]

print("Feature summary:")
print("Total features:", len(feature_contract["raw_features"]))
print("Numeric features:", len(feature_contract["numeric_features"]))
print("Categorical features:", len(feature_contract["categorical_features"]))

print("\nSelected threshold:")
print(scoring_contract["threshold"])

print("\nSample feature schema:")
for item in feature_contract["feature_schema"][:10]:
    print(item)

print("\nSpark pipeline contents:")

spark_model_path = f"{ARTIFACT_PATH}/sparkml"

for artifact in client.list_artifacts(
    RUN_ID,
    spark_model_path
):
    print(artifact.path)

print("\nSaved pipeline stages:")

for artifact in client.list_artifacts(
    RUN_ID,
    f"{spark_model_path}/stages"
):
    print(artifact.path)
