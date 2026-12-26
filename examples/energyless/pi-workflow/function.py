"""
Workflow pi-integration: calcolo di pi greco come integrale
    pi = integrale tra 0 e 1 di 4*sqrt(1 - x^2) dx
dall'esempio multiversion_workflow.py del prof. Russo Russo, adattato a
Serverledge.

Struttura: 5 rami in parallelo (integrate su un quinto di [a, b] ciascuno) ->
reduce, come i 5 rami di prime-search di Pallagrosi.
Serverledge passa da un task all'altro solo valori semplici (Int, Float, Text,
array) e al fan-in assegna a reduce i valori per nome: per questo ogni ramo è
una funzione a sé, che conosce il proprio intervallo (PI_CHUNK) e restituisce il
suo integrale con il nome p<i>.

Una sola immagine, configurata al build (Dockerfile, ARG):
  PI_TASK   = integrate | reduce
  PI_CHUNK  = 0..4                       (solo integrate: quale quinto)
  PI_METHOD = simpson | trapezoid        (solo integrate)
  PI_N      = numero di pannelli         (solo integrate)

Implementazioni di integrate (parametri dell'esempio del professore x100;
adattivo, Gauss e Monte Carlo esclusi perché dominanti o dominati):
  simpson,   N = 1e7  -> funzione base
  trapezoid, N = 1e7  -> variante 1
  simpson,   N = 6400 -> variante 2

La funzione si calcola a blocchi di BLOCK punti, così la memoria resta bassa
anche con molti pannelli.
"""
import math
import os

import numpy as np

N_CHUNKS = 5          # deve coincidere con i rami di workflow-pi.json
BLOCK = 1_000_000


def f(x):
    """Integrando 4*sqrt(1 - x^2), su array numpy."""
    return 4.0 * np.sqrt(np.maximum(1.0 - x * x, 0.0))


def integrate_trapezoid(a, b, n):
    """Regola dei trapezi composta: n pannelli, n + 1 valutazioni di f."""
    h = (b - a) / n
    total = 0.0
    for start in range(0, n + 1, BLOCK):
        idx = np.arange(start, min(start + BLOCK, n + 1))
        w = np.ones(idx.size)
        w[idx == 0] = 0.5
        w[idx == n] = 0.5
        total += float(np.dot(w, f(a + idx * h)))
    return h * total


def integrate_simpson(a, b, n):
    """Regola di Simpson composta: n pannelli (n pari), pesi h/3 x (1,4,2,...,4,1)."""
    if n % 2:
        raise ValueError("Simpson richiede un numero pari di pannelli")
    h = (b - a) / n
    total = 0.0
    for start in range(0, n + 1, BLOCK):
        idx = np.arange(start, min(start + BLOCK, n + 1))
        w = np.where(idx % 2 == 1, 4.0, 2.0)
        w[idx == 0] = 1.0
        w[idx == n] = 1.0
        total += float(np.dot(w, f(a + idx * h)))
    return h / 3.0 * total


METHODS = {"simpson": integrate_simpson, "trapezoid": integrate_trapezoid}


def integrate(params):
    """Integra f sul quinto PI_CHUNK di [a, b] e restituisce {"p<i>": valore}."""
    chunk = int(os.environ.get("PI_CHUNK", "0"))
    method = METHODS[os.environ.get("PI_METHOD", "simpson")]
    n = int(float(os.environ.get("PI_N", "10000000")))
    a = float(params.get("a", 0.0))
    b = float(params.get("b", 1.0))
    edges = np.linspace(a, b, N_CHUNKS + 1)
    lo, hi = float(edges[chunk]), float(edges[chunk + 1])
    return {f"p{chunk}": method(lo, hi, n)}


def reduce(params):
    """Somma gli integrali parziali p0 ... p4 (somma compensata)."""
    parts = [float(params[f"p{i}"]) for i in range(N_CHUNKS)]
    pi = math.fsum(parts)
    return {"pi": pi, "error": abs(pi - math.pi)}


def handler(params, context):
    if os.environ.get("PI_TASK", "integrate") == "reduce":
        return reduce(params)
    return integrate(params)