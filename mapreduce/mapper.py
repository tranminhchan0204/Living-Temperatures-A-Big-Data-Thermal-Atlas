#!/usr/bin/env python3
#each reading forward 30 calendar days, S preserves observed dates.
import csv
import datetime as dt
import math
import sys


def map_rows(source, output):
    for row in csv.reader(source):
        if row == ['site_id', 'date', 'temp_mean_c']:
            continue
        if len(row) != 3:
            raise ValueError(f'Expected three CSV fields: {row!r}')
        site, day, value = row
        if not site or any(c in site for c in '|,\t\r\n'):
            raise ValueError(f'Invalid site ID: {site!r}')
        date = dt.date.fromisoformat(day)
        temp = float(value) if value else None
        if temp is not None and not math.isfinite(temp):
            raise ValueError('Temperature must be finite or empty (null)')
        print(f'{site}|{date}\tS', file=output)
        if temp is not None:
            for k in range(30):
                print(f'{site}|{date + dt.timedelta(days=k)}\t{k},{temp}', file=output)


if __name__ == '__main__':
    map_rows(sys.stdin, sys.stdout)
