import time
import json
import requests
from bs4 import BeautifulSoup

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
    r = requests.get(url, timeout=10)
    soup = BeautifulSoup(r.text, 'html.parser')
    items = []
    
    # En fonction de chaque site, les articles peuvent être dans des balises différentes.
    # Pour l'exemple, on va cibler des articles génériques.
    for tag in soup.find_all(['article', 'h3'])[:5]:  # Prendre les 5 premiers articles
        title = tag.get_text().strip()
        items.append(title)
    
    return items

# Fonction pour créer un événement avec un titre d'article
def to_event(title, source):
    return {
        "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        "source": source,
        "headline": title,
        # Détection basique de la zone (exemple : "Middle East" si "Israel" ou "Gaza" dans le titre)
        "region": "Middle East" if "Israel" in title or "Gaza" in title else "Global",
        "predicted_impact": "oil_up" if "oil" in title.lower() or "pipeline" in title.lower() else "unknown"
    }

# Fonction principale pour scraper en boucle
if __name__ == '__main__':
    while True:
        for site in SITES:
            try:
                titles = parse_site_listing(site)
                for t in titles:
                    # Créer un événement pour chaque titre trouvé
                    evt = to_event(t, site)
                    
                    # Enregistrer les événements dans un fichier JSON
                    with open('scraper_output.json', 'a') as f:
                        json.dump(evt, f)
                        f.write("\n")  # Séparateur entre les événements
            except Exception as e:
                print("Erreur:", e)
        
        time.sleep(60)  # Scrape toutes les 60 secondes
