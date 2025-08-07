import json
import csv
import smtplib
from email.message import EmailMessage
from kafka import KafkaConsumer
import rdflib
from patient_data import get_patient_disease, get_patient_age,get_patient_sex
import math
# === Configuration ===
ONTOLOGY_PATH = r"C:\\Users\\User\\Documents\\KafkaPythonProject\\ICD10CM.ttl"
ALERT_LOG_FILE = "alerts.log"
CSV_EXPORT_FILE = "semantic_alerts.csv"
KAFKA_TOPIC = "health_data_topic"

# === Email Config ===
EMAIL_ADDRESS = "aya.ayoubi95.ay@gmail.com"
EMAIL_PASSWORD = "qaoj wwfj ooii lfqr"  # Use a Gmail App Password
EMAIL_TO = "hssmidris@gmail.com"

# === Load Ontology ===
g = rdflib.Graph()
g.parse(ONTOLOGY_PATH, format="turtle")
print("✅ Ontology loaded.")

LABEL_PROPERTIES = [rdflib.RDFS.label, rdflib.SKOS.prefLabel, rdflib.DCTERMS.title]

# === Kafka Setup ===
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# === Helpers ===
def get_class_uri_by_label(label):
    for prop in LABEL_PROPERTIES:
        for s, p, o in g.triples((None, prop, None)):
            if str(o).strip().lower() == label.strip().lower():
                return s
    return None

def get_label(uri):
    for prop in LABEL_PROPERTIES:
        for _, _, o in g.triples((uri, prop, None)):
            label = str(o)
            return label
    return str(uri)

def get_ancestors_with_self(node):
    ancestors = set([node])
    stack = [node]
    while stack:
        current = stack.pop()
        for _, _, parent in g.triples((current, rdflib.RDFS.subClassOf, None)):
            if parent not in ancestors:
                ancestors.add(parent)
                stack.append(parent)
    return ancestors

def get_lineage_path(uri):
    """
    Return the lineage path of the disease by following its ancestry.
    """
    path = []
    visited = set()
    def dfs(u):
        if u in visited:
            return
        visited.add(u)
        for _, _, parent in g.triples((u, rdflib.RDFS.subClassOf, None)):
            dfs(parent)
        path.append(get_label(u))
    dfs(uri)
    path.reverse()  # Reverse to show root-to-leaf path
    return path









def calculate_similarity(disease_label, target_label="heart failure"):
    """
    Calculate the semantic similarity between the disease_label and the target_label (default "heart failure")
    using Lin's similarity measure.
    
    Args:
        disease_label (str): The disease label for which similarity needs to be calculated.
        target_label (str): The target disease label to compare against (default "heart failure").
    
    Returns:
        float: Similarity score between the two concepts.
    """
    # Get the URIs for the disease and target disease (e.g., heart failure)
    disease_uri = get_class_uri_by_label(disease_label)
    target_uri = get_class_uri_by_label(target_label)
    
    if not disease_uri or not target_uri:
        print(f"DEBUG: Either disease or target disease URI not found in the ontology.")
        return 0  # Return 0 if the disease or target is not found in the ontology

    # Get the common ancestor (most specific common node) between the two diseases
    common_ancestor = None
    for ancestor in get_ancestors_with_self(disease_uri):
        if ancestor in get_ancestors_with_self(target_uri):
            common_ancestor = ancestor
            break
    
    if not common_ancestor:
        print(f"DEBUG: No common ancestor found for {disease_label} and {target_label}.")
        return 0  # Return 0 if no common ancestor is found

    # Calculate the probabilities (P) for the disease, target, and common ancestor
    P_disease = calculate_probability(disease_uri)
    P_target = calculate_probability(target_uri)
    P_common_ancestor = calculate_probability(common_ancestor)
    
    # Debugging log for probabilities
    print(f"DEBUG: P(disease) = {P_disease}, P(target) = {P_target}, P(common ancestor) = {P_common_ancestor}")
    
    # Handle cases where probabilities are zero to avoid math domain error
    if P_disease <= 0 or P_target <= 0 or P_common_ancestor <= 0:
        print(f"DEBUG: Invalid probability (<=0) found for disease '{disease_label}' or target '{target_label}'. Returning similarity = 0.")
        return 0  # Return 0 if any of the probabilities are zero or invalid

    # Apply Lin's similarity measure formula
    similarity = (2 * math.log(P_common_ancestor)) / (math.log(P_disease) + math.log(P_target))
    
    # Debugging log for similarity score
    print(f"DEBUG: Similarity score for '{disease_label}' with '{target_label}': {similarity}")
    
    return similarity

def calculate_probability(uri):
    """
    Calculate the probability of a concept (disease) in the ontology based on its frequency.
    
    Args:
        uri (URIRef): The URI of the concept in the ontology.
    
    Returns:
        float: The probability of the concept.
    """
    # Debugging log for URI being processed
    print(f"DEBUG: Calculating probability for URI: {uri}")

    total_concepts = len(list(g.subjects()))  # Total number of concepts in the ontology
    concept_count = len(list(g.subjects(predicate=rdflib.RDFS.subClassOf, object=uri)))  # Count of this concept
    
    # Debugging log for concept count and total concepts
    print(f"DEBUG: Total concepts in the ontology = {total_concepts}, Concept count for '{uri}' = {concept_count}")
    
    probability = concept_count / total_concepts if total_concepts else 0
    
    # Debugging log for the final calculated probability
    print(f"DEBUG: Probability for URI '{uri}' = {probability}")
    
    return probability





 






def get_comorbidities(disease_label):
    """
    Fetch comorbidities for a given disease label using ontology.
    This function will return comorbidities linked via 'has_comorbidity_with',
    and it will propagate comorbidities from parent classes to subclasses.
    """
    disease_uri = get_class_uri_by_label(disease_label)
    comorbidities = set()
    processed_diseases = set()  # Track processed diseases to avoid recursion loops

    if disease_uri:
        # Step 1: Get comorbidities for the exact disease (self)
        HAS_COMORBIDITY = rdflib.URIRef("http://purl.bioontology.org/ontology/ICD10CM/has_comorbidity_with")  # Replace with actual URI for the property
        for _, _, comorbidity_uri in g.triples((disease_uri, HAS_COMORBIDITY, None)):
            comorbidity_name = get_label(comorbidity_uri)
            comorbidity_name = comorbidity_name.strip().lower()  # Ensure consistent matching
            comorbidities.add(comorbidity_name)

        # Step 2: Propagate comorbidities from parent classes (subclass inheritance)
        ancestors = get_ancestors_with_self(disease_uri)
        
        for ancestor in ancestors:
            ancestor_label = get_label(ancestor).strip().lower()
            if ancestor_label in processed_diseases:
                continue  # Skip already processed ancestors
            
            processed_diseases.add(ancestor_label)
            
            # Get comorbidities for the ancestor (parent class)
            for _, _, comorbidity_uri in g.triples((ancestor, HAS_COMORBIDITY, None)):
                comorbidity_name = get_label(comorbidity_uri)
                comorbidity_name = comorbidity_name.strip().lower()  # Ensure consistent matching
                comorbidities.add(comorbidity_name)
                
            # Propagate comorbities from subclasses of the ancestor as well
            for _, _, subclass_uri in g.triples((None, rdflib.RDFS.subClassOf, ancestor)):
                subclass_label = get_label(subclass_uri).strip().lower()
                if subclass_label in processed_diseases:
                    continue
                processed_diseases.add(subclass_label)
                comorbidity_names = get_comorbidities(subclass_label)
                comorbidities.update(comorbidity_names)

    return list(comorbidities)

def matches_heart_comorbidity(comorbidities, disease_label):
    circulatory_system_class_uri = rdflib.URIRef("http://purl.bioontology.org/ontology/ICD10CM/I00-I99")  # Replace with actual URI
    matched_disease = None
    matched_comorbidities = []

    # Check if the disease itself is a subclass of 'Diseases of the circulatory system (I00-I99)'
    disease_uri = get_class_uri_by_label(disease_label)
    if disease_uri:
        disease_ancestors = get_ancestors_with_self(disease_uri)
        if circulatory_system_class_uri in disease_ancestors:
            matched_disease = disease_label  # Disease matched
            print(f"DEBUG: Disease '{disease_label}' is a subclass of 'Diseases of the circulatory system (I00-I99)'")

    # Always check each comorbidity, even if the disease itself was a match
    for comorbidity in comorbidities:
        comorbidity_uri = get_class_uri_by_label(comorbidity)
        if comorbidity_uri:
            comorbidity_ancestors = get_ancestors_with_self(comorbidity_uri)
            if circulatory_system_class_uri in comorbidity_ancestors:
                matched_comorbidities.append(comorbidity)
                print(f"DEBUG: Comorbidity '{comorbidity}' is a subclass of 'Diseases of the circulatory system (I00-I99)'")

    # If no circulatory comorbidities were found, indicate that
    if not matched_comorbidities:
        print(f"DEBUG: No circulatory system comorbidities found for disease '{disease_label}'")

    # Return matched disease and comorbidities
    return matched_disease, matched_comorbidities

# === Logging and Exporting Functions ===
def log_alert(patient_id, heart_rate, disease_label, matched_comorbidities, matched_disease, reason):
    age = get_patient_age(patient_id)
    sex = get_patient_sex(patient_id)

    valid_comorbidities = [str(comorbidity) for comorbidity in matched_comorbidities if comorbidity]
    if not valid_comorbidities:
        valid_comorbidities = ['None']

    with open(ALERT_LOG_FILE, 'a') as f:
        comorbidity_names = ", ".join(valid_comorbidities)
        disease_status = f"Matched Disease: {matched_disease}" if matched_disease else "Disease Not Matched"
        f.write(
            f"[ALERT] Patient {patient_id}: HR={heart_rate} bpm | Age: {age} | Sex: {sex} | "
            f"Disease: {disease_label} | {disease_status} | circulatory system Comorbidities: {comorbidity_names} | "
            f"Reason: {reason}\n"
        )

    print(f"DEBUG: Alert logged for Patient {patient_id} with reason: {reason}")

def export_to_csv(patient_id, heart_rate, disease_label, matched_comorbidities, matched_disease, reason):
    age = get_patient_age(patient_id)
    sex = get_patient_sex(patient_id)

    headers = ['Patient ID', 'Heart Rate', 'Disease', 'Disease Match Status', 'Age', 'Sex',
               'Circulatory System Comorbidities', 'Reason']

    comorbidity_names = [str(comorbidity) for comorbidity in matched_comorbidities if comorbidity]
    if not comorbidity_names:
        comorbidity_names = ['None']

    disease_status = f"Matched Disease: {matched_disease}" if matched_disease else "Disease Not Matched"
    row = [patient_id, heart_rate, disease_label, disease_status, age, sex,
           ", ".join(comorbidity_names), reason]

    try:
        with open(CSV_EXPORT_FILE, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            if f.tell() == 0:
                writer.writerow(headers)
            writer.writerow(row)
        print(f"DEBUG: Data exported to CSV for Patient {patient_id} with reason: {reason}")
    except Exception as e:
        print(f"❌ CSV export failed: {e}")

def send_email_alert(patient_id, heart_rate, disease_label, matched_comorbidities, matched_disease, reason):
    age = get_patient_age(patient_id)
    sex = get_patient_sex(patient_id)

    subject = f"\U0001f6a8 Alert: Patient {patient_id} at Risk!"
    disease_status = f"Matched Disease: {matched_disease}" if matched_disease else "Disease Not Matched"
    explanation = "\n\nHeart-related comorbidities detected:\n" + \
        "\n".join(f"- {c}" for c in matched_comorbidities) if matched_comorbidities else ""

    body = (
        f"Patient {patient_id} (Age: {age}, Sex: {sex}) has a heart rate of {heart_rate} bpm.\n"
        f"Disease '{disease_label}' has triggered the alert.\n"
        f"{disease_status}{explanation}\n\n"
        f"Reason for alert: {reason}"
    )

    msg = EmailMessage()
    msg['Subject'] = subject
    msg['From'] = EMAIL_ADDRESS
    msg['To'] = EMAIL_TO
    msg.set_content(body)

    try:
        with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
            smtp.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            smtp.send_message(msg)
        print(f"DEBUG: Email sent for Patient {patient_id} with reason: {reason}")
    except Exception as e:
        print(f"❌ Failed to send email: {e}")

def check_alert_conditions(patient_id, disease_label, heart_rate):
    age = get_patient_age(patient_id)
    sex = get_patient_sex(patient_id)

    if age == "Unknown":
        print(f"DEBUG: Skipping alert for Patient {patient_id} because age is Unknown.")
        return False, None, None, None  # Add extra slot for reason

    try:
        age = int(age)
    except ValueError:
        age = None

    comorbidities_including_parents = get_comorbidities(disease_label)
    print(f"DEBUG: Comorbidities for disease '{disease_label}': {', '.join(comorbidities_including_parents)}")

    disease_uri = get_class_uri_by_label(disease_label)
    if disease_uri:
        disease_lineage = get_lineage_path(disease_uri)
        print(f"DEBUG: Lineage path for disease '{disease_label}': {' → '.join(disease_lineage)}")

    # === Step 1: Predefined case match ===
    case_matched = False
    matched_case = None

    predefined_cases = {
        "other obesity": "Obesity and Heart Disease",
        "essential (primary) hypertension": "Hypertension and Heart Disease",
        "chronic kidney disease (ckd)": "Chronic Kidney Disease and Heart Disease",
        "type 2 diabetes mellitus": "Diabetes and Cardiovascular Disease",
        "chronic obstructive pulmonary disease with (acute) exacerbation": "Severe Asthma and Heart Disease",
        "atrial septal defect": "Heart Defects and Heart Disease"
    }

    print(f"DEBUG: Checking if disease or its parent matches a predefined case...")
    for predefined_case, case_name in predefined_cases.items():
        predefined_case_uri = get_class_uri_by_label(predefined_case)
        if predefined_case_uri:
            disease_ancestors = get_ancestors_with_self(disease_uri)
            if predefined_case_uri in disease_ancestors:
                case_matched = True
                matched_case = case_name
                print(f"DEBUG: Disease '{disease_label}' is a child of '{predefined_case}'")
                break

    matched_disease, matched_comorbidities = matches_heart_comorbidity(comorbidities_including_parents, disease_label)

    if case_matched:
        print(f"DEBUG: Applying alert logic for Disease = {disease_label} | Age = {age} | HR = {heart_rate} | Case = {matched_case}")

        # (same thresholds)
        if matched_case == "Obesity and Heart Disease":
            if sex == "Female" and age > 50 and (heart_rate > 110 or heart_rate < 55):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"
            elif sex == "Male" and age > 50 and (heart_rate > 100 or heart_rate < 50):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"

        elif matched_case == "Hypertension and Heart Disease":
            if sex == "Female" and age > 60 and (heart_rate > 110 or heart_rate < 55):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"
            elif sex == "Male" and age > 60 and (heart_rate > 100 or heart_rate < 50):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"

        elif matched_case == "Chronic Kidney Disease and Heart Disease":
            if sex == "Female" and age > 50 and (heart_rate > 95 or heart_rate < 60):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"
            elif sex == "Male" and age > 50 and (heart_rate > 90 or heart_rate < 55):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"

        elif matched_case == "Diabetes and Cardiovascular Disease":
            if sex == "Female" and age > 65 and (heart_rate > 105 or heart_rate < 60):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"
            elif sex == "Male" and age > 65 and (heart_rate > 100 or heart_rate < 55):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"

        elif matched_case == "Severe Asthma and Heart Disease":
            if sex == "Female" and age > 45 and (heart_rate > 110 or heart_rate < 50):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"
            elif sex == "Male" and age > 45 and (heart_rate > 100 or heart_rate < 50):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"

        elif matched_case == "Heart Defects and Heart Disease":
            if sex == "Female" and age > 40 and (heart_rate > 115 or heart_rate < 55):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"
            elif sex == "Male" and age > 40 and (heart_rate > 110 or heart_rate < 50):
                return True, matched_disease, matched_comorbidities, f"Predefined Case: {matched_case}"

    # === Step 2: Fallback similarity ===
    similarity_score = calculate_similarity(disease_label)
     #print(f"DEBUG: Similarity score for '{disease_label}' with 'Heart Failure': {similarity_score}")
    if similarity_score >= 0.9:
        if (heart_rate > 120 or heart_rate < 50):
            print(f"DEBUG: Fallback similarity triggered for '{disease_label}' (Similarity: {similarity_score})")
            return True, matched_disease, matched_comorbidities, f"Similarity Fallback: {similarity_score:.2f}"

    print(f"DEBUG: No alert conditions met for '{disease_label}'.")
    return False, None, None, None


# Main loop logic
for message in consumer:
    data = message.value
    patient_id = data['patient_id']
    heart_rate = data['heart_rate']
    disease_label = get_patient_disease(patient_id)

    alert_triggered, matched_disease, matched_comorbidities, reason = check_alert_conditions(patient_id, disease_label, heart_rate)

    if alert_triggered:
        log_alert(patient_id, heart_rate, disease_label, matched_comorbidities, matched_disease, reason)
        export_to_csv(patient_id, heart_rate, disease_label, matched_comorbidities, matched_disease, reason)
        send_email_alert(patient_id, heart_rate, disease_label, matched_comorbidities, matched_disease, reason)
        print(f"🚨 ALERT TRIGGERED: Patient {patient_id} | Reason: {reason}")
    else:
        print(f"✅ No alert for Patient {patient_id}: HR={heart_rate} | Disease: {disease_label}")

    print("-" * 50)

