#!/usr/bin/env python3
#reduce sorted gauge-day keys to CSV, null readings don't count
import csv
import sys


def reduce_rows(source, output):
    writer = csv.writer(output, lineterminator='\n')
    current = None
    marker = False
    sums = [0.0, 0.0]
    counts = [0, 0]

    def emit():
        if current is not None and marker:
            site, date = current.split('|')
            means = [f'{s / n:.4f}' if n else '' for s, n in zip(sums, counts)]
            writer.writerow([site, date, means[0], counts[0], means[1], counts[1]])

    for line in source:
        key, value = line.rstrip('\n').split('\t')
        if key != current:
            emit()
            current, marker, sums, counts = key, False, [0.0, 0.0], [0, 0]
        if value == 'S':
            if marker:
                raise ValueError(f'Duplicate gauge-day: {key}')
            marker = True
            continue
        lag, temp = value.split(',')
        lag, temp = int(lag), float(temp)
        if not 0 <= lag < 30:
            raise ValueError(f'Invalid lag: {lag}')
        sums[1] += temp
        counts[1] += 1
        if lag <= 6:
            sums[0] += temp
            counts[0] += 1
    emit()


if __name__ == '__main__':
    reduce_rows(sys.stdin, sys.stdout)
