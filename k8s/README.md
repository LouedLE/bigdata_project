# k8s

Aucun manifest Kubernetes supplementaire n'est utilise.

Le pipeline tourne dans le pod du service Onyxia `vscode-pyspark` (namespace
`user-l-lebeldepenguilly-ece`). Spark est lance en mode `local[*]` : le driver et les
executors partagent la JVM du pod. Ce choix est justifie dans le rapport (section choix
techniques) par la taille du jeu de donnees (moins de 5 Mo) et par les mesures de
`results/benchmark.csv`.
