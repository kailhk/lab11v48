#Лабораторна робота No 11
#Варіант 48. Турнірні майданчики
#Завдання 2. Перевірка резерву кортів
from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Callable

#Обчислення (id, C, S) для однієї партії, функція на рівні модуля, щоб її могли імпортувати робочі процеси
def process_batch(batch: tuple) -> tuple[int, int, int]:
    batch_id = batch[0]
    m = batch[1]
    values = batch[2:2 + m]
    if m == 0:
        return (batch_id, 0, 0)#порожня партія без відібраних позицій
    h = max(values)#найбільше значення в партії
    count = 0
    total = 0
    for i, x in enumerate(values, start=1):
        #відбираються позиції i > 1, i непарне і x < h
        if i > 1 and i % 2 == 1 and x < h:
            count += 1
            total += h - x#внесок позиції
    return (batch_id, count, total)

#Режим 1. Послідовно
def sequential(rows: Any, worker: Callable[[tuple], tuple]) -> list[tuple]:
    results: list[tuple] = []
    for row in rows:
        results.append(worker(row))
    return results

#Режим 2. Пул процесів, кожна партія є окремою задачею
def parallel(rows: Any, workers: int, worker: Callable[[tuple], tuple]) -> list[tuple]:
    if len(rows) == 0:
        return []#для порожнього набору пул не запускаємо
    with ProcessPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(worker, row) for row in rows]
        return [future.result() for future in futures]

#Зіставлення результатів усіх режимів за ідентифікаторами
def results_agree(expected_ids: Any, *modes: Any) -> bool:
    expected = set(expected_ids)
    reference: dict[Any, tuple] | None = None
    for mode in modes:
        current: dict[Any, tuple] = {}
        for item in mode:
            if len(item) == 0:
                return False
            item_id = item[0]
            if item_id in current:
                return False#на один ідентифікатор лише один результат
            current[item_id] = tuple(item)
        if set(current.keys()) != expected:
            return False#немає зайвих і пропущених ідентифікаторів
        if reference is None:
            reference = current
        elif current != reference:
            return False#дані за ідентифікатором мають збігатися
    return True


def _read_rows(count: int) -> list[tuple]:
    rows: list[tuple] = []
    while len(rows) < count:
        line = sys.stdin.readline()
        if line == "":
            break
        if line.strip() == "":
            continue
        rows.append(tuple(int(part) for part in line.split()))
    return rows


def main() -> None:
    first_line = sys.stdin.readline()
    while first_line != "" and first_line.strip() == "":
        first_line = sys.stdin.readline()
    if first_line == "":
        return
    n, k = (int(part) for part in first_line.split())
    rows = _read_rows(n)

    expected_ids = set(row[0] for row in rows)

    seq_results = sequential(rows, process_batch)
    par_results = parallel(rows, k, process_batch)

    if not results_agree(expected_ids, seq_results, par_results):
        raise RuntimeError("Результати режимів не збігаються.")

    #До переліку входять лише партії з C > 0, порядок: спадання S, спадання C, зростання id
    chosen = [item for item in seq_results if item[1] > 0]
    chosen.sort(key=lambda item: (-item[2], -item[1], item[0]))

    total_c = sum(item[1] for item in seq_results)
    total_s = sum(item[2] for item in seq_results)

    print("Збіг: так")
    print(f"Партій з результатом: {len(chosen)}")
    for item in chosen:
        print(f"{item[0]} {item[1]} {item[2]}")
    print(f"Разом: {total_c} {total_s}")
    if chosen:
        print(f"Лідер: {chosen[0][0]}")
    else:
        print("Лідер: -")


if __name__ == '__main__':
    main()