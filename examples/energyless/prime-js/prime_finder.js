// Variante JavaScript di prime-finder (workflow prime-search di Pallagrosi).
// Traduzione fedele di prime-finder/function.py: stesso input, stesso
// algoritmo (divisioni successive con passo 6), stesso output (utility 1).
//
// Input:  {"start": <int>, "end": <int>}  (intervallo [start, end))
// Output: {"PrimesFound": <numero di primi nell'intervallo>}

function isPrime(n) {
  if (n <= 1) return false;
  if (n <= 3) return true;
  if (n % 2 === 0 || n % 3 === 0) return false;
  for (let i = 5; i * i <= n; i += 6) {
    if (n % i === 0 || n % (i + 2) === 0) return false;
  }
  return true;
}

function countPrimes(start, end) {
  let count = 0;
  for (let i = start; i < end; i++) {
    if (isPrime(i)) count++;
  }
  return count;
}

module.exports = (params, ctx) => {
  if (params["start"] === undefined || params["end"] === undefined) {
    return { "Error": "I parametri 'start' e 'end' sono obbligatori" };
  }
  const start = parseInt(params["start"], 10);
  const end = parseInt(params["end"], 10);
  return { "PrimesFound": countPrimes(start, end) };
};
