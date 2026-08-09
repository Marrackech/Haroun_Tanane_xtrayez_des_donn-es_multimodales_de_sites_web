# 📰 CheckIt.AI — Multimodal Fake News Data Pipeline

Pipeline de **collecte, transformation et monitoring de données multimodales** destiné à alimenter un système d'intelligence artificielle de détection de désinformation.

Le projet est réalisé dans le cadre d'une mission fictive pour **CheckIt.AI**, une startup spécialisée dans la détection automatique des fake news.

L'objectif est de construire une infrastructure capable de récupérer automatiquement des publications contenant **du texte et des images**, de les nettoyer et de les normaliser, puis de les charger dans une base de données exploitable par les futurs modèles de Machine Learning.

---

## 🎯 Objectif du projet

CheckIt.AI souhaite enrichir son moteur d'analyse de désinformation avec des données multimodales.

Le projet consiste à construire un pipeline permettant de :

1. identifier des sources pertinentes ;
2. extraire automatiquement les publications ;
3. associer correctement le texte et les images ;
4. nettoyer et normaliser les données ;
5. contrôler leur qualité ;
6. automatiser le processus avec Apache Airflow ;
7. stocker les données dans un format exploitable ;
8. suivre les performances du pipeline via un dashboard.

Le pipeline constitue ainsi une **brique d'acquisition de données** destinée à de futurs modèles de détection de fake news multimodales.

---

## 🧩 Architecture

```text
                 SOURCES DE DONNÉES
                         │
          ┌──────────────┼──────────────┐
          │              │              │
        APIs          RSS feeds      Web pages
          │              │              │
          └──────────────┼──────────────┘
                         │
                         ▼
                 ┌───────────────┐
                 │   Extraction  │
                 │ Python / API  │
                 │ Scraping      │
                 └───────┬───────┘
                         │
                         ▼
                 ┌───────────────┐
                 │ Transformation│
                 │ Nettoyage     │
                 │ Normalisation │
                 │ Validation    │
                 └───────┬───────┘
                         │
                         ▼
                 ┌───────────────┐
                 │  Data Storage │
                 │ JSON / CSV /  │
                 │ Parquet / DB  │
                 └───────┬───────┘
                         │
                         ▼
                 ┌───────────────┐
                 │   Monitoring  │
                 │ KPI / Logs    │
                 │ Alertes       │
                 └───────┬───────┘
                         │
                         ▼
                    Streamlit
                     Dashboard
```

L'ensemble du processus est orchestré par **Apache Airflow**.

---

## 🔎 1. Exploration des sources

Plusieurs sources multimodales sont étudiées afin d'identifier celles qui permettent de récupérer simultanément :

* le titre ;
* le contenu textuel ;
* une ou plusieurs images ;
* la date de publication ;
* l'URL ;
* les métadonnées disponibles ;
* les éventuels labels de fiabilité ou de véracité.

Les sources peuvent inclure :

* APIs d'actualités ;
* flux RSS ;
* datasets publics ;
* plateformes proposant des données de publications ;
* sites web accessibles légalement.

Pour chaque source, les éléments suivants sont étudiés :

| Critère        | Analyse                               |
| -------------- | ------------------------------------- |
| Modalité texte | Présence et qualité du contenu        |
| Modalité image | URL, format et accessibilité          |
| Langue         | Langue des publications               |
| Labels         | Présence et fiabilité des annotations |
| Format         | JSON, CSV, HTML, API...               |
| Extraction     | API, RSS, scraping...                 |
| Licence        | Conditions d'utilisation              |
| Qualité        | Complétude et cohérence               |

Une attention particulière est portée à la distinction entre **opinion controversée** et **désinformation**.

Une opinion controversée relève d'un point de vue subjectif, tandis que la désinformation correspond à une information objectivement fausse diffusée intentionnellement dans le but de tromper ou manipuler.

---

## 🕷️ 2. Extraction automatisée

Des scripts Python modulaires sont développés pour récupérer les données.

Les différentes responsabilités sont séparées :

```text
Source
  │
  ▼
Connexion
  │
  ▼
Extraction
  │
  ▼
Parsing
  │
  ▼
Validation
  │
  ▼
Sauvegarde
```

Les scripts intègrent notamment :

* gestion des requêtes HTTP ;
* parsing JSON ou HTML ;
* récupération des images ;
* association texte-image ;
* gestion des erreurs ;
* logs ;
* paramètres configurables ;
* sauvegarde structurée.

Technologies possibles :

* `requests`
* `BeautifulSoup`
* `Scrapy`
* `Selenium`
* `feedparser`

Les limitations d'API, quotas et conditions d'utilisation sont prises en compte.

---

## 🧹 3. Transformation des données

Les données brutes sont ensuite transformées dans un pipeline reproductible.

Les principales opérations sont :

* nettoyage du texte ;
* suppression des valeurs invalides ;
* normalisation des champs ;
* validation des URLs ;
* validation des images ;
* contrôle des dates ;
* harmonisation des formats ;
* association texte-image ;
* génération de champs dérivés.

Exemple de structure finale :

```json
{
  "id": "unique_id",
  "title": "Article title",
  "text": "Article content...",
  "image_url": "https://example.com/image.jpg",
  "source_url": "https://example.com/article",
  "source": "news_source",
  "language": "fr",
  "publication_date": "2026-01-15",
  "label": null,
  "domain": "example.com"
}
```

Le pipeline utilise également le logging afin de conserver une trace des opérations réalisées.

---

## 🗂️ 4. Schéma conceptuel

Le modèle conceptuel décrit les informations nécessaires au futur système de Machine Learning.

```mermaid
erDiagram
    PUBLICATION {
        string id
        string title
        string text
        date publication_date
        string source_url
        string source
        string language
        string domain
        string label
    }

    IMAGE {
        string image_id
        string image_url
        string format
        int width
        int height
    }

    PUBLICATION ||--o{ IMAGE : contains
```

La relation entre publication et image est particulièrement importante puisque le futur système devra exploiter les deux modalités.

---

## ⚙️ 5. Orchestration avec Apache Airflow

Le pipeline ETL est automatisé avec **Apache Airflow**.

Le DAG est organisé en plusieurs tâches :

```text
extract_data
      │
      ▼
validate_raw_data
      │
      ▼
transform_data
      │
      ▼
validate_images
      │
      ▼
load_data
      │
      ▼
generate_metrics
```

Chaque étape est indépendante afin de faciliter :

* le debugging ;
* la maintenance ;
* la reprise après erreur ;
* l'observabilité ;
* l'évolution du pipeline.

Les tâches sont implémentées avec des opérateurs Python lorsque cela est pertinent.

---

## 📊 6. Data Quality

La qualité des données est suivie à travers plusieurs indicateurs.

### Complétude

* % de publications contenant du texte ;
* % de publications contenant une image ;
* % de publications contenant les deux modalités ;
* % de champs obligatoires renseignés.

### Validité

* % d'URLs accessibles ;
* % d'images valides ;
* % de dates correctement parsées ;
* % de textes exploitables.

### Cohérence

* correspondance texte-image ;
* doublons ;
* formats ;
* langues ;
* cohérence des métadonnées.

---

## 📈 7. Dashboard

Un dashboard **Streamlit** permet de suivre l'état du pipeline.

Les principaux KPI affichés sont :

* nombre de publications collectées ;
* nombre de publications valides ;
* taux de données complètes ;
* taux d'images accessibles ;
* nombre de doublons ;
* durée d'exécution ;
* statut des différentes étapes ;
* erreurs rencontrées.

L'objectif est de fournir une vision compréhensible aussi bien pour les profils techniques que métier.

---

## 🚨 8. Monitoring

Le plan de monitoring repose sur trois niveaux :

### Logs

Chaque étape du pipeline génère des logs permettant d'identifier les erreurs.

### KPI

Les indicateurs de qualité sont calculés à chaque exécution.

### Alertes

Des seuils peuvent être définis afin de détecter automatiquement :

* une chute du volume de données ;
* une augmentation du taux d'erreur ;
* une diminution du taux d'images valides ;
* une source devenue indisponible ;
* une augmentation anormale du temps d'exécution.

---

## 🛡️ Sécurité

Le pipeline doit également prendre en compte la sécurité des données.

Les bonnes pratiques comprennent :

* authentification aux APIs ;
* stockage sécurisé des clés API ;
* variables d'environnement ;
* contrôle des accès à la base ;
* chiffrement des données sensibles ;
* limitation des droits des utilisateurs et services.

Les clés et secrets ne doivent jamais être versionnés dans Git.

---

## 🧪 Tests

Des tests sont prévus sur les principales fonctions du pipeline :

* extraction ;
* parsing ;
* nettoyage ;
* validation ;
* association texte-image ;
* sauvegarde ;
* gestion des erreurs.

Les tests doivent notamment vérifier qu'une publication sans image ou avec une image inaccessible est correctement identifiée.

---

## 📁 Structure du projet

```text
checkitai-multimodal-pipeline/
│
├── dags/
│   └── multimodal_etl.py
│
├── src/
│   ├── extraction/
│   │   ├── api_client.py
│   │   ├── rss_client.py
│   │   └── scraper.py
│   │
│   ├── transformation/
│   │   ├── cleaning.py
│   │   ├── validation.py
│   │   └── normalization.py
│   │
│   └── storage/
│       └── loader.py
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── samples/
│
├── dashboard/
│   └── app.py
│
├── tests/
│   ├── test_extraction.py
│   ├── test_transformation.py
│   └── test_validation.py
│
├── docs/
│   ├── sources.md
│   ├── data_schema.md
│   └── monitoring.md
│
├── requirements.txt
├── docker-compose.yml
├── README.md
└── .gitignore
```

---

## 🛠️ Technologies

### Data Engineering

* Python
* Apache Airflow
* Pandas

### Acquisition

* REST APIs
* RSS
* Requests
* BeautifulSoup
* Scrapy / Selenium selon les besoins

### Data Quality

* Python
* Pandas
* Logging

### Visualisation

* Streamlit
* Matplotlib / Plotly

### Stockage

* JSON
* CSV
* Parquet
* SQL / NoSQL selon les besoins du pipeline

---

## 🚀 Installation

Créer un environnement virtuel :

```bash
python -m venv .venv
source .venv/bin/activate
```

Installer les dépendances :

```bash
pip install -r requirements.txt
```

Configurer les variables d'environnement :

```bash
cp .env.example .env
```

Puis renseigner les éventuelles clés API nécessaires.

---

## ▶️ Exécution

Extraction :

```bash
python src/extraction/api_client.py
```

Transformation :

```bash
python src/transformation/cleaning.py
```

Validation :

```bash
python src/transformation/validation.py
```

Dashboard :

```bash
streamlit run dashboard/app.py
```

Le pipeline complet est destiné à être exécuté automatiquement par Airflow.

---

## 📌 Livrables

Le projet produit les livrables suivants :

* rapport d'exploration des sources ;
* scripts d'extraction automatisée ;
* pipeline de transformation ;
* schéma conceptuel des données ;
* DAG Apache Airflow ;
* preuves d'exécution du pipeline ;
* dashboard KPI ;
* plan de monitoring ;
* documentation technique.

---

## 🎯 Definition of Done

Le pipeline est considéré comme fonctionnel lorsque :

* plusieurs sources multimodales ont été identifiées ;
* les données texte et image sont correctement associées ;
* l'extraction peut être exécutée automatiquement ;
* les données sont nettoyées et normalisées ;
* les données invalides sont détectées ;
* le pipeline ETL peut être orchestré par Airflow ;
* les KPI de qualité sont calculés ;
* les erreurs sont journalisées ;
* le dashboard permet de suivre le pipeline ;
* le processus est reproductible et documenté.

---

## 🔮 Perspectives

Cette infrastructure pourra ensuite servir de base à un système de **détection multimodale de désinformation** combinant :

```text
              Publication
             /           \
            ▼             ▼
         Texte           Image
           │               │
           ▼               ▼
       NLP Model       Vision Model
           │               │
           └───────┬───────┘
                   ▼
          Multimodal Model
                   │
                   ▼
          Fake News Score
```

Le pipeline d'acquisition constitue ainsi la première brique permettant d'alimenter les futurs modèles de NLP, Computer Vision et Multimodal AI.

---

## 👤 Contexte

**Projet :** CheckIt.AI
**Domaine :** Data Engineering / Multimodal AI
**Rôle :** Data Engineer Junior
**Objectif :** Acquisition automatisée de données multimodales pour la détection de désinformation
**Langage :** Python
