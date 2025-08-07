# Define patient data: Patient ID -> {disease, age, sex}
patient_profiles = {
    # Core 6 comorbidity cases
    "Patient1": {"disease": "Essential (primary) hypertension", "age": 70, "sex": "Male"},                                          # Case 1: Hypertension
    "Patient2": {"disease": "Type 2 diabetes mellitus with ketoacidosis", "age": 70, "sex": "Female"},                            # Case 3: Diabetes
    "Patient3": {"disease": "Chronic kidney disease (CKD)", "age": 55, "sex": "Male"},                                           # Case 2: CKD
    "Patient4": {"disease": "Chronic obstructive pulmonary disease with (acute) exacerbation", "age": 50, "sex": "Female"},          # Case 4: Severe asthma/COPD
    "Patient5": {"disease": "Atrial septal defect", "age": 45, "sex": "Male"},                                                           # Case 5: Heart defect
    "Patient6": {"disease": "Obesity, class 1", "age": 52, "sex": "Female"},                                                        # Case 6: Obesity

    # Additional non-heart-related patients (valid ICD-10 CM diseases)
    "Patient7": {"disease": "Unspecified malignant neoplasm of skin of nose", "age": 60, "sex": "Female"},                      # ICD-10: C34.90
    # ✅ New patient to test semantic similarity fallback
    "Patient8": {"disease": "Cardiomyopathy", "age": 65, "sex": "Male"},                                                           # Not predefined but similar to Heart Failure

}

# Function to get disease
def get_patient_disease(patient_id):
    """
    Fetch the disease label for a given patient ID.
    """
    return patient_profiles.get(patient_id, {}).get("disease", "Unknown")

# Function to get age
def get_patient_age(patient_id):
    """
    Fetch the age for a given patient ID.
    """
    return patient_profiles.get(patient_id, {}).get("age", "Unknown")

# Function to get sex
def get_patient_sex(patient_id):
    """
    Fetch the sex for a given patient ID.
    """
    return patient_profiles.get(patient_id, {}).get("sex", "Unknown")
