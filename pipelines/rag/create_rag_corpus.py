import os
from vertexai import init
from google.cloud import aiplatform

PROJECT_ID = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
BUCKET_RAW = os.environ["BUCKET_RAW"]

init(project=PROJECT_ID, location=REGION)

# Referencia inicial. Dependiendo de tu SDK exacto, la API RAG puede variar.
# Usa este script como base y ajusta con la versión instalada.
print("Proyecto y región inicializados para Vertex AI RAG.")
print(f"Documentos esperados en: gs://{BUCKET_RAW}/docs/")
