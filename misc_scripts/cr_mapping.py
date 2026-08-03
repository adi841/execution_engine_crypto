
import pandas as pd
import json 
import requests

url = "https://portal.coinroutes.com/api/currency_pairs/"

payload={}
headers = {
  'Authorization': 'Token eee13888d6c7ce370b61e7d74387ea4af666ca77',
}

response = requests.request("GET", url, headers=headers, data=payload)
currency_data = response.json()

exchange = 'binancefutures'
json_dump_dict = {}
for coin_ls in currency_data:

    ####
    exchn = [x for x in coin_ls['exchanges'] if x['slug'] == exchange]

    if len(exchn) == 0:
        continue
    
    if coin_ls['slug'] in json_dump_dict:
        print("Duplicate coin_ls: ", coin_ls['slug'])
        import ipdb; ipdb.set_trace()

    exchn = exchn[0]

    json_dump_dict[coin_ls['slug']] = {}
    json_dump_dict[coin_ls['slug']]['tick_size'] = exchn['tick_size']
    json_dump_dict[coin_ls['slug']]['min_order_size'] = exchn['min_order_size']
    json_dump_dict[coin_ls['slug']]['min_qty_inc'] = exchn['min_qty_incr']


with open("cr_coin_info.json", "w") as outfile:
    json.dump(json_dump_dict, outfile, indent=4)

