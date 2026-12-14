package risk

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

// randomCov builds a well-conditioned PSD matrix F F' / k + diag.
func randomCov(n int, seed int64) [][]float64 {
	rng := rand.New(rand.NewSource(seed))
	k := 3
	f := make([][]float64, n)
	for i := range f {
		f[i] = make([]float64, k)
		for j := range f[i] {
			f[i][j] = rng.NormFloat64() * 0.1
		}
	}
	cov := make([][]float64, n)
	for i := range cov {
		cov[i] = make([]float64, n)
		for j := range cov[i] {
			for l := 0; l < k; l++ {
				cov[i][j] += f[i][l] * f[j][l]
			}
		}
		cov[i][i] += 0.01 + 0.02*rng.Float64()
	}
	return cov
}

func TestAllocatorsRegistryAndInvariants(t *testing.T) {
	reg := NewAllocators()
	for _, name := range builtinMethods {
		if _, ok := reg.Lookup(name); !ok {
			t.Fatalf("allocator %s missing", name)
		}
	}
	if _, err := Allocate("nope", Input{}); err == nil {
		t.Fatal("unknown method accepted")
	}
	for _, n := range []int{1, 2, 10, 60, 140} {
		cov := randomCov(n, int64(n))
		scores := make([]float64, n)
		for i := range scores {
			scores[i] = float64(i%5) - 2
		}
		for _, name := range builtinMethods {
			w, err := Allocate(name, Input{Cov: cov, Scores: scores, RiskAversion: 1})
			if err != nil {
				t.Fatalf("%s n=%d: %v", name, n, err)
			}
			sum := 0.0
			for _, v := range w {
				if v < -1e-12 || math.IsNaN(v) {
					t.Fatalf("%s n=%d negative/NaN weight %v", name, n, v)
				}
				sum += v
			}
			if len(w) != n || math.Abs(sum-1) > 1e-6 {
				t.Fatalf("%s n=%d weights sum %v len %d", name, n, sum, len(w))
			}
		}
	}
}

func TestMinVarianceFallbackMatchesActiveSet(t *testing.T) {
	cov := randomCov(12, 7)
	exact, err := LongOnlyMinVariance(cov, 2000, 1e-10)
	if err != nil {
		t.Fatal(err)
	}
	approx, err := SimplexMinVariance(cov)
	if err != nil {
		t.Fatal(err)
	}
	for i := range approx {
		if math.Abs(approx[i]-exact.Weights[i]) > 1e-5 {
			t.Fatalf("simplex fallback diverges at %d: %v vs %v", i, approx[i], exact.Weights[i])
		}
	}
}

func TestLedoitWolfIntensity(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	rows := make([][]float64, 40)
	for i := range rows {
		common := rng.NormFloat64()
		rows[i] = []float64{common + rng.NormFloat64(), common + rng.NormFloat64(), rng.NormFloat64(), rng.NormFloat64()}
	}
	lw, err := EstimateCovariance(rows, CovOptions{Kind: CovLedoitWolf})
	if err != nil {
		t.Fatal(err)
	}
	if lw.Shrinkage < 0 || lw.Shrinkage > 1 || lw.Samples != 40 {
		t.Fatalf("intensity %+v", lw)
	}
	sample, _ := EstimateCovariance(rows, CovOptions{})
	manual, _ := EstimateCovariance(rows, CovOptions{Kind: CovShrunk, Shrinkage: lw.Shrinkage})
	for i := range lw.Matrix {
		if math.Abs(lw.Matrix[i][i]-sample.Matrix[i][i]) > 1e-12 {
			t.Fatal("variances must be preserved")
		}
		for j := range lw.Matrix {
			if math.Abs(lw.Matrix[i][j]-manual.Matrix[i][j]) > 1e-12 {
				t.Fatal("LW must equal shrink with its intensity")
			}
		}
	}
	if !IsPositiveDefinite(lw.Matrix) {
		t.Fatal("LW estimate not PD")
	}
}

func TestCholeskyKernelsAgree(t *testing.T) {
	for _, n := range []int{5, 47, 255, 256, 300} {
		a := randomCov(n, int64(100+n))
		ls, sc, ok := choleskyScalar(a, maxDiag(a))
		lg, sg, ok2 := choleskyGonum(a, maxDiag(a))
		if !ok || !ok2 || sc != sg {
			t.Fatalf("n=%d ok=%v/%v", n, ok, ok2)
		}
		for i := range ls {
			for j := 0; j <= i; j++ {
				if math.Abs(ls[i][j]-lg[i][j]) > 1e-9 {
					t.Fatalf("n=%d L[%d][%d] %v vs %v", n, i, j, ls[i][j], lg[i][j])
				}
			}
		}
	}
	bad := [][]float64{{1, 2}, {2, 1}}
	if IsPositiveDefinite(bad) {
		t.Fatal("indefinite accepted")
	}
	a := randomCov(6, 9)
	l, scale, _ := Cholesky(a)
	b := []float64{1, 2, 3, 4, 5, 6}
	x := SolveCholesky(l, b)
	// x solves (a/scale) x = b, hence a x = scale*b.
	for i := range a {
		got := 0.0
		for j := range a {
			got += a[i][j] * x[j]
		}
		if math.Abs(got-scale*b[i]) > 1e-8 {
			t.Fatalf("solve residual row %d: %v vs %v", i, got, scale*b[i])
		}
	}
}

func maxDiag(a [][]float64) float64 {
	m := 0.0
	for i := range a {
		m = math.Max(m, a[i][i])
	}
	return m
}

func BenchmarkAllocators(b *testing.B) {
	for _, n := range []int{10, 100, 500} {
		cov := randomCov(n, int64(n))
		scores := make([]float64, n)
		for i := range scores {
			scores[i] = float64(i%7) - 3
		}
		for _, name := range builtinMethods {
			if name == MethodRiskParity {
				continue
			}
			b.Run(fmt.Sprintf("%s/N=%d", name, n), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if _, err := Allocate(name, Input{Cov: cov, Scores: scores, RiskAversion: 1}); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkCholesky(b *testing.B) {
	for _, n := range []int{10, 30, 48, 100, 500} {
		a := randomCov(n, int64(n))
		s := maxDiag(a)
		b.Run(fmt.Sprintf("scalar/N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				choleskyScalar(a, s)
			}
		})
		b.Run(fmt.Sprintf("gonum/N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				choleskyGonum(a, s)
			}
		})
	}
}
