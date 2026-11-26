# Validation locale du laboratoire 07, partie 2

L'essai Locust a exécuté des paires création-suppression sur Store Manager durant 60 secondes, avec 50 utilisateurs et une montée de 5 utilisateurs par seconde. Il a enregistré 4 702 créations, 4 691 suppressions et zéro erreur HTTP.

Les mesures proviennent du scénario par paires testé localement. Le scénario de référence de l'équipe dans `locustfiles/locustfile.py` utilise des tâches de création et de suppression distinctes.

`diagnostic-mysql.csv` contient les erreurs observées avant la réutilisation du moteur SQLAlchemy. `api.jsonl` contient les statuts HTTP des essais pour les trois rôles.

La branche Store Manager à réviser est `equipe11/labo07-connexions` dans Lab05, avec `Labo07` comme base.
