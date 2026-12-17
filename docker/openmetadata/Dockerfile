# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Ingestion OpenMetadata ALLÉGÉE, lancée à la demande (make demo-governance).
# L'image officielle openmetadata/ingestion embarque Airflow (plusieurs Go) ; ici seulement
# le client Python et les connecteurs Delta Lake « storage » et PostgreSQL (base source maintenance) (delta-rs : lit le _delta_log sur S3,
# sans Spark ni métastore Hive).
# =============================================================================
ARG GENERATOR_BASE_IMAGE
FROM ${GENERATOR_BASE_IMAGE}
ARG OPENMETADATA_INGESTION_PIP
RUN pip install --no-cache-dir "openmetadata-ingestion[deltalake-storage,postgres]==${OPENMETADATA_INGESTION_PIP}"
# - pandas : utilisé par le connecteur Delta Lake mais absent de l'extra deltalake-storage ;
# - jaraco.* : les versions récentes publient des noms normalisés (jaraco_functools) que le
#   pkg_resources de setuptools 70 (imposé par openmetadata-ingestion) ne reconnaît pas,
#   ce qui casse keyring et donc le test de connexion PostgreSQL.
RUN pip install --no-cache-dir "pandas==2.2.3" "jaraco.functools==4.0.1" "jaraco.context==5.3.0" && pip check
WORKDIR /gouvernance
ENTRYPOINT []
CMD ["python", "/gouvernance/demo_openmetadata.py"]
