# Imagem do Cloud Run Job "lancador-dataflow" (Trabalho Final).
# O job só ENVIA o pipeline ao Dataflow e termina em ~1 minuto; o processamento roda nos workers
# do Dataflow, que usam a mesma versão do Beam e do Python (3.12) desta imagem.
FROM python:3.12-slim
WORKDIR /app
# Dependências primeiro: se só o pipeline.py mudar, o Docker reaproveita esta camada.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline.py enviar_pipeline.sh ./
ENTRYPOINT ["bash", "enviar_pipeline.sh"]
