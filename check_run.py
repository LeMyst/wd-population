"""
Check on Wikidata the populations written by the runs of a script, from their EditGroups batches.

Usage: python check_run.py <script> <batch> [<batch>...]

<script> is the level the batches updated: regions, departements, arrondissements, cantons, communes or
arrondissements_municipaux. <batch> is the id of the EditGroups batch logged by a run ("EditGroups batch of this run:
https://editgroups.toolforge.org/b/CB/<batch>/"): give every batch of a level run several times.

Each item edited by the batches must have exactly one population (P1082) on the census date of config.py, stated in the
Populations de référence of the year (annees/<year>/config.py), equal to the population of the CSV for its INSEE code,
at preferred rank with the reason "most recent value" (P7452), and no other preferred population. The items already up
to date are not in the batches. Wikidata is read anonymously.
"""
import logging
import sys
import time

import requests

from common import csv_rows, point_in_time, stated_in, wbi_config, year

logging.getLogger().setLevel(logging.INFO)  # common logs everything at the debug level for the runs

API = 'https://www.wikidata.org/w/api.php'
EDITGROUPS_API = 'https://editgroups.toolforge.org/api/b/CB/{}/'
COMMUNES = 'donnees_communes.csv' if year >= '2019' else 'Communes.csv'

# The CSV, the property of the INSEE code, and the columns of the code and of the population of each level, as in its script
LEVELS = {
    'regions': ('donnees_regions.csv', 'P2585', 0, 5),
    'departements': ('donnees_departements.csv', 'P2586', 2, 7),
    'arrondissements': ('donnees_arrondissements.csv', 'P3423', 5, 8),
    'cantons': ('donnees_cantons.csv', 'P2506', 4, 7),
    'communes': (COMMUNES, 'P374', 6, 8),
    'arrondissements_municipaux': ('donnees_communes.csv', 'P374', 6, 8),
}

session = requests.Session()
session.headers['User-Agent'] = wbi_config['USER_AGENT']


def get(url, params=None):
    """The JSON of a GET request, tried again when the server asks to wait (HTTP 429) or fails (connection, HTTP 5xx)."""
    for _ in range(10):
        try:
            response = session.get(url, params=params, timeout=120)
        except (requests.ConnectionError, requests.Timeout):
            time.sleep(10)
            continue
        if response.status_code == 429 or response.status_code >= 500:
            retry_after = response.headers.get('Retry-After', '')
            time.sleep(int(retry_after) if retry_after.isdigit() else 10)
            continue
        response.raise_for_status()
        return response.json()
    raise RuntimeError(f'Too many failures on {url}')


def batch_items(batch):
    """The items edited by an EditGroups batch: the contributions of its author between its first and its last edit."""
    try:
        info = get(EDITGROUPS_API.format(batch))
    except requests.HTTPError:
        print(f'batch {batch}: unknown to EditGroups (no edit yet?)')
        return set()
    params = {'action': 'query', 'format': 'json', 'list': 'usercontribs', 'ucuser': info['author'], 'ucstart': info['started'],
              'ucend': info['ended'], 'ucdir': 'newer', 'uclimit': 'max', 'ucprop': 'title|comment'}
    items = set()
    while True:
        data = get(API, params)
        items.update(contribution['title'] for contribution in data['query']['usercontribs'] if batch in contribution.get('comment', ''))
        if 'continue' not in data:
            break
        params.update(data['continue'])
    print(f'batch {batch}: {len(items)} items ({info["nb_pages"]} pages for EditGroups)')
    return items


def snak_ids(snaks):
    """The ids of the item values of snaks."""
    return [snak.get('datavalue', {}).get('value', {}).get('id') for snak in snaks]


def check(entity, code_property, populations):
    """The INSEE code of an item, and the problems of its population statements."""
    claims = entity.get('claims', {})
    codes = [claim['mainsnak'].get('datavalue', {}).get('value') for claim in claims.get(code_property, []) if claim['rank'] != 'deprecated']
    code = next((code for code in codes if code in populations), None)
    if code is None:
        return None, [f'no {code_property} code of the CSV: {codes}']

    statements = claims.get('P1082', [])
    census = [statement for statement in statements
              if any(snak.get('datavalue', {}).get('value', {}).get('time', '').startswith(point_in_time[:11]) for snak in statement.get('qualifiers', {}).get('P585', []))
              and any(stated_in in snak_ids(reference['snaks'].get('P248', [])) for reference in statement.get('references', []))]
    if len(census) != 1:
        return code, [f'{len(census)} populations of {year} stated in {stated_in}']

    statement = census[0]
    problems = []
    amount = int(float(statement['mainsnak']['datavalue']['value']['amount']))
    if amount != populations[code]:
        problems.append(f'population {amount} instead of {populations[code]}')
    if statement['rank'] != 'preferred':
        problems.append(f'rank {statement["rank"]}')
    if snak_ids(statement.get('qualifiers', {}).get('P7452', [])) != ['Q71533355']:
        problems.append('no reason "most recent value" (P7452 Q71533355)')
    other_preferred = [other['id'] for other in statements if other is not statement and other['rank'] == 'preferred']
    if other_preferred:
        problems.append(f'other preferred populations: {other_preferred}')
    return code, problems


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in LEVELS:
        sys.exit(__doc__)
    file_name, code_property, code_column, population_column = LEVELS[sys.argv[1]]
    populations = {row[code_column]: int(row[population_column]) for row in csv_rows(file_name)}

    items = set()
    for batch in sys.argv[2:]:
        items |= batch_items(batch)
    items = sorted(items)

    codes, problems = set(), []
    for start in range(0, len(items), 50):
        data = get(API, {'action': 'wbgetentities', 'format': 'json', 'ids': '|'.join(items[start:start + 50]), 'props': 'claims'})
        for item_id, entity in data['entities'].items():
            code, item_problems = check(entity, code_property, populations)
            codes.add(code)
            problems += [f'{item_id} ({code}): {problem}' for problem in item_problems]

    print(f'{len(items)} items checked, {len(codes - {None})} of the {len(populations)} codes of {file_name}, {len(problems)} problems')
    for problem in problems:
        print(problem)
    sys.exit(1 if problems else 0)


if __name__ == '__main__':
    main()
