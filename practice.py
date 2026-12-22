"""Small independent calculation for the CSV lab. Run with Python 3.11."""
import csv
from pathlib import Path
from decimal import Decimal
from collections import Counter

base = Path(__file__).parent / 'sample'
widths = dict(restaurant=12, users=12, food=4, menu=6, orders=19, order_items=7, reviews=7)
data = {name: {} for name in widths}
headers = {}
seen = set()

def apply(folder):
    for path in sorted((base / folder).glob('*/*.csv')):
        table = path.parent.name
        if path in seen:
            continue
        with path.open(newline='', encoding='utf-8') as f:
            reader = csv.reader(f)
            header = next(reader)
            assert len(header) == widths[table] and header == headers.setdefault(table, header)
            ids = set()
            for row in reader:
                assert len(row) == len(header)
                key = row[1] if header[0] == '_idx' else row[0]
                assert key and key not in ids
                ids.add(key)
                data[table][key] = dict(zip(header, row))
        seen.add(path)

def reconcile():
    orders = data['orders']
    amounts = Counter()
    for line in data['order_items'].values():
        assert line['order_id'] in orders and line['f_id'] in data['food']
        amounts[line['order_id']] += Decimal(line['line_amount'])
    for key, order in orders.items():
        assert order['user_id'] in data['users'] and order['r_id'] in data['restaurant']
        assert amounts[key] == Decimal(order['subtotal'])
    delivered = [o for o in orders.values() if o['order_status'] == 'Delivered']
    return len(orders), len(delivered), sum(Decimal(o['sales_amount']) for o in delivered)

if __name__ == '__main__':
    for folder, expected in [('base',(3,2,700)), ('change',(4,4,1120)), ('change',(4,4,1120))]:
        apply(folder)
        result = reconcile()
        print(folder, 'orders, delivered, sales INR =', *result)
        assert result == expected
