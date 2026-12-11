Pas de manifest Kubernetes applique a la main : le service Jupyter-pyspark a ete lance depuis le catalogue Onyxia.
L'essai de Spark en mode Kubernetes (executeurs dans des pods) a echoue a cause du quota du namespace
(voir src/run_spark.sh, evidence/04_essai_kubernetes.png et evidence/logs/k8s_attempt.txt).
