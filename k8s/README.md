Pas de manifest Kubernetes applique a la main : le service Jupyter-pyspark a ete lance depuis le catalogue Onyxia.
L'essai de Spark en mode Kubernetes (executeurs dans des pods) a echoue a cause du quota du namespace
(voir src/run_spark.sh, evidence/04_essai_kubernetes.png et evidence/logs/k8s_attempt.txt).

## Quota du namespace (kubectl describe resourcequota)
```
Name:             onyxia-quota
Namespace:        user-m-jouault-ece
Resource          Used    Hard
--------          ----    ----
count/pods        1       8
limits.cpu        2       4
limits.memory     2000Mi  4Gi
requests.cpu      200m    1
requests.memory   400Mi   1Gi
requests.storage  10Gi    20Gi
```
