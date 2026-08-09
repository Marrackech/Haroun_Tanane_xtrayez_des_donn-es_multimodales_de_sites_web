# Plan de monitoring — Pipeline ETL CheckItAI

## Objectif
Assurer la fiabilite et la detection rapide d'anomalies sur le pipeline
d'extraction de donnees multimodales (NewsAPI, RSS, Kaggle/Fakeddit) en
production.

## Frequence de verification

| Verification | Frequence | Methode |
|---|---|---|
| Execution du DAG | Quotidienne (schedule `@daily`) | Airflow scheduler |
| Sante des logs | A chaque run | Lecture automatique des logs de tache |
| Quota API NewsAPI | Quotidienne | Verification du code retour HTTP (429 = quota depasse) |
| Integrite des flux RSS | Hebdomadaire | Test manuel des URLs de flux |
| Volume de donnees | A chaque run | Comparaison au volume moyen des 7 derniers jours |

## Seuils d'alerte

| Metrique | Seuil normal | Seuil d'alerte | Action |
|---|---|---|---|
| Taux de validation | > 90% | < 70% | Verifier les filtres texte/image, alerter |
| Duree totale du pipeline | < 30s | > 120s | Verifier connectivite reseau / quota API |
| Volume NewsAPI | 15-20 articles | 0 article | Verifier cle API / quota (100 req/jour) |
| Volume RSS | 30-40 articles | < 5 articles | Verifier disponibilite des flux (changement d'URL) |
| Echec de tache Airflow | 0 echec | >= 1 echec | Consulter les logs, relancer manuellement |

## Gestion des erreurs

- **Retries automatiques** : chaque tache Airflow est configuree avec
  `retries=1` — un echec transitoire (timeout reseau) est retente
  automatiquement avant d'etre marque en echec definitif.
- **Logs structures** : chaque fonction d'extraction logue le nombre
  d'entrees recuperees et les erreurs rencontrees (`logger.error`,
  `logger.warning`), consultables dans l'UI Airflow ou les fichiers
  `$AIRFLOW_HOME/logs/`.
- **Erreurs de quota API** : NewsAPI free tier limite a 100 requetes/jour.
  Si le quota est atteint, \LaTeXa fonction retourne une liste vide plutot que
  de bloquer le pipeline (le reste des taches continue de s'executer).
- **Erreurs de flux RSS** : `feedparser` gere nativement les flux mal
  formes (`feed.bozo`) sans lever d'exception bloquante — un flux cassé
  est ignore, pas fatal pour le run.

## Points de vigilance specifiques a ce projet

- **Acces API tiers instables** : experience concrete avec l'API Reddit,
  dont la politique d'acces a change en cours de projet (voir rapport
  d'exploration). Le plan de monitoring doit inclure une veille reguliere
  des conditions d'usage des APIs externes utilisees.
- **Environnement local (macOS)** : un probleme de fork-safety
  (`OBJC_DISABLE_INITIALIZE_FORK_SAFETY`) a bloque l'execution des taches
  reseau sous Airflow en local. A documenter pour toute personne reprenant
  ce projet sur Mac.
- **Qualite des labels Fakeddit** : les labels sont derives du subreddit
  source, pas verifies individuellement — a surveiller si le dataset est
  etendu au-dela de l'echantillon initial.

## Escalade

En cas d'echec persistant (> 3 runs consecutifs en echec) : notification
a l'equipe technique et passage en investigation manuelle avant toute
relance automatique.
