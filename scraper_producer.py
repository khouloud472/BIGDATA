import time
import json
import requests
from bs4 import BeautifulSoup
from kafka import KafkaProducer

# Définir les sites à scraper
SITES = [
    'https://www.reuters.com/world/',
    'https://www.bbc.com/news/world',
    'https://www.cnn.com/world',
    'https://www.aljazeera.com/news/',
    'https://www.theguardian.com/world',
    'https://www.nytimes.com/section/world'
]

# Fonction pour parser les articles de chaque site
def parse_site_listing(url):
    try:
        r = requests.get(url, timeout=10)
        soup = BeautifulSoup(r.text, 'html.parser')
        items = []
        
        for tag in soup.find_all(['article', 'h3'])[:5]:  # Prendre les 5 premiers articles
            title = tag.get_text().strip()
            items.append(title)
        
        return items
    except Exception as e:
        print(f"Erreur lors du scraping de {url}: {e}")
        return []

# Fonction pour créer un événement avec un titre d'article
def to_event(title, source):
    return {
        "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        "source": source,
        "headline": title,
        "region": "Middle East" if "Israel" in title or "Gaza" in title else "Global",
        "predicted_impact": "oil_up" if "oil" in title.lower() or "pipeline" in title.lower() else "unknown"
    }

# Fonction pour envoyer des événements vers Kafka
def send_to_kafka(event):
    try:
        producer = KafkaProducer(
            bootstrap_servers='localhost:9092',  # Adresse du broker Kafka
            value_serializer=lambda v: json.dumps(v).encode('utf-8')  # Sérialisation de l'événement en JSON
        )
        producer.send('news', value=event)  # Envoie l'événement vers le topic "news"
        print(f"Événement envoyé à Kafka: {event}")
    except Exception as e:
        print(f"Erreur lors de l'envoi à Kafka: {e}")

# Fonction principale pour scraper en boucle
if __name__ == '__main__':
    while True:
        for site in SITES:
            try:
                titles = parse_site_listing(site)
                for title in titles:
                    # Créer un événement pour chaque titre trouvé
                    evt = to_event(title, site)
                    
                    # Envoyer l'événement vers Kafka
                    send_to_kafka(evt)
            
            except Exception as e:
                print("Erreur lors du traitement:", e)
        
        time.sleep(60)  # Scrape toutes les 60 secondes
