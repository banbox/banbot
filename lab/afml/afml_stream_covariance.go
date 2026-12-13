package afml

import (
	"context"
	"errors"
	"io"
	"math"

	"github.com/banbox/banbot/pkg/stats"

	"gonum.org/v1/gonum/mat"

	stat "github.com/banbox/banbot/factor/stat"
	"github.com/banbox/banbot/pkg/stats/risk"
)

// FitStreamingPCA consumes one row chunk at a time until io.EOF, never retaining
// the training matrix. next may reuse its buffers after returning a chunk.
func FitStreamingPCA(ctx context.Context, next func(context.Context) ([][]float64, error), components int, standardize bool) (stat.PCAModel, error) {
	if ctx == nil || next == nil || components < 1 {
		return stat.PCAModel{}, errors.New("afml: invalid streaming PCA")
	}
	var stream risk.CovarianceStream
	for {
		if err := ctx.Err(); err != nil {
			return stat.PCAModel{}, err
		}
		rows, err := next(ctx)
		if err == io.EOF {
			if len(rows) != 0 {
				return stat.PCAModel{}, errors.New("afml: EOF accompanied by rows")
			}
			break
		}
		if err != nil {
			return stat.PCAModel{}, err
		}
		if err = stream.Add(rows); err != nil {
			return stat.PCAModel{}, err
		}
	}
	mean, cov, err := stream.Covariance()
	if err != nil {
		return stat.PCAModel{}, err
	}
	p := len(mean)
	if components > p {
		return stat.PCAModel{}, errors.New("afml: too many streaming PCA components")
	}
	model := stat.PCAModel{Mean: mean, Scale: make([]float64, p)}
	matrix := mat.NewSymDense(p, nil)
	for i := range p {
		model.Scale[i] = 1
		if standardize {
			if cov[i][i] <= 0 {
				return stat.PCAModel{}, errors.New("afml: constant streaming PCA feature")
			}
			model.Scale[i] = math.Sqrt(cov[i][i])
		}
	}
	for i := range p {
		for j := 0; j <= i; j++ {
			v := cov[i][j] / model.Scale[i] / model.Scale[j]
			if !stats.IsFinite(v) {
				return stat.PCAModel{}, errors.New("afml: streaming PCA overflow")
			}
			matrix.SetSym(i, j, v)
		}
	}
	var eigen mat.EigenSym
	if !eigen.Factorize(matrix, true) {
		return stat.PCAModel{}, errors.New("afml: streaming PCA decomposition")
	}
	values := eigen.Values(nil)
	var vectors mat.Dense
	eigen.VectorsTo(&vectors)
	for k := range components {
		col := p - 1 - k
		v := values[col]
		if v < -1e-10*math.Max(1, values[p-1]) {
			return stat.PCAModel{}, errors.New("afml: negative streaming PCA eigenvalue")
		}
		model.Eigenvalues = append(model.Eigenvalues, math.Max(0, v))
		row := make([]float64, p)
		pivot := 0
		for i := range p {
			row[i] = vectors.At(i, col)
			if math.Abs(row[i]) > math.Abs(row[pivot]) {
				pivot = i
			}
		}
		if row[pivot] < 0 {
			for i := range row {
				row[i] = -row[i]
			}
		}
		model.Loadings = append(model.Loadings, row)
	}
	if err := ctx.Err(); err != nil {
		return stat.PCAModel{}, err
	}
	return model, nil
}

// ProjectPCAColumnBlocks is source20.14's sum of Z_b W_b. Blocks must partition
// all model columns, and every loaded block must have the same row order.
// load returns raw (unstandardized) values; the frozen model supplies scaling.
// Concurrent loader calls must have independent buffers until each call is
// consumed. Missing values reject rather than implicitly fill or drop rows.
func ProjectPCAColumnBlocks(ctx context.Context, model stat.PCAModel, blocks [][]int, workers int, load func(context.Context, []int) ([][]float64, error)) ([][]float64, error) {
	p := len(model.Mean)
	seen := make([]bool, p)
	owned := make([][]int, len(blocks))
	if p == 0 || len(model.Scale) != p || len(model.Loadings) == 0 || load == nil {
		return nil, errors.New("afml: invalid block PCA model")
	}
	for j := range p {
		if !stats.IsFinite(model.Mean[j]) || !stats.IsFinite(model.Scale[j]) || model.Scale[j] <= 0 {
			return nil, errors.New("afml: invalid block PCA scaling")
		}
	}
	for _, row := range model.Loadings {
		if len(row) != p {
			return nil, errors.New("afml: invalid block PCA loadings")
		}
		for _, v := range row {
			if !stats.IsFinite(v) {
				return nil, errors.New("afml: nonfinite block PCA loading")
			}
		}
	}
	model.Mean = append([]float64(nil), model.Mean...)
	model.Scale = append([]float64(nil), model.Scale...)
	loadings := make([][]float64, len(model.Loadings))
	for i, row := range model.Loadings {
		loadings[i] = append([]float64(nil), row...)
	}
	model.Loadings = loadings
	for i, block := range blocks {
		if len(block) == 0 {
			return nil, errors.New("afml: empty column block")
		}
		owned[i] = append([]int(nil), block...)
		for _, j := range block {
			if j < 0 || j >= p || seen[j] {
				return nil, errors.New("afml: duplicate/invalid column block")
			}
			seen[j] = true
		}
	}
	for _, ok := range seen {
		if !ok {
			return nil, errors.New("afml: incomplete column partition")
		}
	}
	return DispatchReduce(ctx, len(blocks), workers, [][]float64(nil), func(ctx context.Context, index int) ([][]float64, error) {
		columns := owned[index]
		rows, err := load(ctx, append([]int(nil), columns...))
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return nil, errors.New("afml: empty column observations")
		}
		out := make([][]float64, len(rows))
		for i, row := range rows {
			if len(row) != len(columns) {
				return nil, errors.New("afml: block dimensions")
			}
			out[i] = make([]float64, len(model.Loadings))
			for k, loading := range model.Loadings {
				for j, col := range columns {
					if !stats.IsFinite(row[j]) {
						return nil, errors.New("afml: invalid column value")
					}
					out[i][k] += (row[j] - model.Mean[col]) / model.Scale[col] * loading[col]
				}
				if !stats.IsFinite(out[i][k]) {
					return nil, errors.New("afml: block projection overflow")
				}
			}
		}
		return out, nil
	}, func(acc, block [][]float64) ([][]float64, error) {
		if acc == nil {
			return block, nil
		}
		if len(acc) != len(block) {
			return nil, errors.New("afml: misaligned column blocks")
		}
		for i := range acc {
			for j := range acc[i] {
				acc[i][j] += block[i][j]
				if !stats.IsFinite(acc[i][j]) {
					return nil, errors.New("afml: reduction overflow")
				}
			}
		}
		return acc, nil
	})
}
