
#web-Scraping
import requests
path = 'https://raw.githubusercontent.com/dbt-labs/jaffle-shop/refs/heads/main/seeds/jaffle-data/'

response = requests.get(path)
data = response.content
print(data)

