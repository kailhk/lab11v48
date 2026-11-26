#Лабораторна робота No 11
#Варіант 48. Турнірні майданчики
#Завдання 1. Вибір майданчиків для парних матчів
from __future__ import annotations

import asyncio
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable
#межі
MIN_WORKERS: int = 2
MAX_WORKERS: int = 4
MAX_ROWS: int = 12

#Обчислення двох показників за умовою
def _calculate(a: int, b: int, c: int) -> tuple[int, int, bool]:
    p = min(a // 2, max(0, b - c))#можливі матчі з двома гравцями
    q = a - 2 * p#гравці без матчу
    selected = p >= 2 and q % 2 == 1#умова потрапляння до добірки
    return p, q, selected

#Обробка одного звернення з блокувальним очікуванням
def process_request(request: tuple) -> tuple[int, int, int, bool]:
    req_id, d, a, b, c = request
    time.sleep(d / 1000)#очікування рівно один раз перед обчисленням
    p, q, selected = _calculate(a, b, c)
    return (req_id, p, q, selected)

#Обробка одного звернення з неблокувальним очікуванням
async def process_request_async(request: tuple) -> tuple[int, int, int, bool]:
    req_id, d, a, b, c = request
    await asyncio.sleep(d / 1000)#очікування рівно один раз перед обчисленням
    p, q, selected = _calculate(a, b, c)
    return (req_id, p, q, selected)

#Режим 1. Послідовно в поточному потоці
def sequential(rows: Any, worker: Callable[[tuple], tuple]) -> list[tuple]:
    results: list[tuple] = []
    for row in rows:
        results.append(worker(row))
    return results

#Режим 2. Пул потоків на workers виконавців
def threaded(rows: Any, workers: int, worker: Callable[[tuple], tuple]) -> list[tuple]:
    if len(rows) == 0:
        return []#для порожнього набору пул не запускаємо
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(worker, row) for row in rows]
        return [future.result() for future in futures]

#Режим 3. Конкурентно в циклі подій
async def asynchronous(rows: Any, workers: int, worker: Callable[[tuple], Any]) -> list[tuple]:
    if len(rows) == 0:
        return []#для порожнього набору корутини не запускаємо
    limit = asyncio.Semaphore(workers)#одночасно очікують щонайбільше workers звернень

    async def run_one(row: tuple) -> tuple:
        async with limit:
            return await worker(row)

    return list(await asyncio.gather(*(run_one(row) for row in rows)))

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

    seq_results = sequential(rows, process_request)
    thread_results = threaded(rows, k, process_request)
    if rows:
        async_results = asyncio.run(asynchronous(rows, k, process_request_async))
    else:
        async_results = []

    if not results_agree(expected_ids, seq_results, thread_results, async_results):
        raise RuntimeError("Результати режимів не збігаються.")

    #Добірка: впорядкування за спаданням P, далі за зростанням Q, далі за зростанням id
    chosen = [item for item in seq_results if item[3]]
    chosen.sort(key=lambda item: (-item[1], item[2], item[0]))

    sum_p = sum(item[1] for item in chosen)
    sum_q = sum(item[2] for item in chosen)

    print("Збіг: так")
    print(f"Відібрано: {len(chosen)}")
    for item in chosen:
        print(f"{item[0]} {item[1]} {item[2]}")
    print(f"Разом: {sum_p} {sum_q}")


if __name__ == '__main__':
    main()