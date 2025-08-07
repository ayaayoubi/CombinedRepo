import json
import time
import random
from kafka import KafkaProducer
from patient_data import get_patient_disease 
# Only reference patient IDs (no disease or age redefinition here)
patients = ["Patient1", "Patient2", "Patient3", "Patient4", "Patient5", "Patient6", "Patient7","Patient8"]

# This assumes patient_profiles is already defined somewhere and accessible in the same scope
# e.g., imported from another module or defined earlier in this script

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Generate heart rate based on disease (referenced from patient_profiles)
def generate_heart_rate(patient_id):
    disease = get_patient_disease(patient_id)

    if disease == "Essential (primary) hypertension":
        return random.randint(95, 140)
    elif disease == "Chronic kidney disease (CKD)":
        return random.randint(45, 95)
    elif disease == "Type 2 diabetes mellitus with ketoacidosis":
        return random.randint(60, 110)
    elif disease == "Chronic obstructive pulmonary disease with (acute) exacerbation":
        return random.randint(90, 130)
    elif disease == "Atrial septal defect":
        return random.randint(60, 120)
    elif disease == "Obesity, class 1":
        return random.randint(95, 130)
    elif disease == "Cardiomyopathy":
        # Generate HR to test the fallback: must exceed 120 to trigger the fallback rule
        return random.randint(125, 140)
    else:
        return random.randint(60, 100)  # Default for non-cardiac cases

# Stream data
while True:
    for patient_id in patients:
        heart_rate = generate_heart_rate(patient_id)

        data = {
            'patient_id': patient_id,
            'timestamp': time.time(),
            'heart_rate': heart_rate
        }

        producer.send('health_data_topic', value=data)
        print(f"Sent data for {patient_id}: HR={heart_rate}")
        time.sleep(1)
