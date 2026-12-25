# CELL 58 - BEHAVIOURAL-ONLY FEATURE CONFIGURATION

# =====================================================
# 1. EXCLUDE PROFILE FEATURES
# =====================================================

PROFILE_EXCLUSION_FEATURES = [
    "account_tenure_months",
    "account_tenure_years",
    "member_age_years",
    "member_source",
    "is_super_flag",
    "is_pension_flag",
    "benefit_type",
    "benefit_class",
    "database_code"
]

# =====================================================
# 2. VERIFY EXCLUSION FEATURES
# =====================================================

missing_exclusion_features = [
    feature
    for feature in PROFILE_EXCLUSION_FEATURES
    if feature not in raw_features
]

assert not missing_exclusion_features, (
    f"Exclusion features not found: "
    f"{missing_exclusion_features}"
)

# =====================================================
# 3. CREATE BEHAVIOURAL FEATURE LIST
# =====================================================

exclusion_set = set(PROFILE_EXCLUSION_FEATURES)

behavioural_numeric_features = [
    feature
    for feature in numeric_features
    if feature not in exclusion_set
]

behavioural_categorical_features = [
    feature
    for feature in categorical_features
    if feature not in exclusion_set
]

behavioural_features = (
    behavioural_numeric_features +
    behavioural_categorical_features
)

# =====================================================
# 4. VALIDATION
# =====================================================

assert len(behavioural_numeric_features) == 73
assert len(behavioural_categorical_features) == 0
assert len(behavioural_features) == 73

assert len(set(behavioural_features)) == 73

assert not (
    set(behavioural_features) &
    exclusion_set
)

assert set(behavioural_features) == (
    set(raw_features) - exclusion_set
)

# =====================================================
# 5. DISPLAY EXCLUDED FEATURES
# =====================================================

print("=== EXCLUDED PROFILE FEATURES ===")

for i, feature in enumerate(
    PROFILE_EXCLUSION_FEATURES, 1
):
    print(f"{i:02d}. {feature}")

print("\n=== RETAINED BEHAVIOURAL FEATURES ===")

for i, feature in enumerate(
    behavioural_features, 1
):
    print(f"{i:02d}. {feature}")

# =====================================================
# 6. CONFIGURATION SUMMARY
# =====================================================

print("\n" + "=" * 70)
print("BEHAVIOURAL FEATURE CONFIGURATION COMPLETED")
print("=" * 70)

print("Original numerical features:", len(numeric_features))
print("Original categorical features:", len(categorical_features))
print("Original raw features:", len(raw_features))

print("Excluded profile features:", len(exclusion_set))

print(
    "Retained numerical features:",
    len(behavioural_numeric_features)
)

print(
    "Retained categorical features:",
    len(behavioural_categorical_features)
)

print(
    "Total retained raw features:",
    len(behavioural_features)
)

print(
    "Estimated transformed dimension:",
    len(behavioural_numeric_features) * 2
)

print("Feature selection verification: PASSED")

print("Ground truth modified: No")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")

print("=" * 70)
