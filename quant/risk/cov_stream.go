package risk

import "errors"

// CovarianceStream retains only count, mean and centered cross-products O(p2).
// Add owns its inputs; invalid chunks do not change the accumulated state.
// The stable parallel mean/M2 merge is an extension supporting source20.6,
// whose supplied example assumes an already computed eigendecomposition.
type CovarianceStream struct {
	count uint64
	mean  []float64
	m2    [][]float64
}

func (s *CovarianceStream) Count() uint64 { return s.count }
func (s *CovarianceStream) Add(rows [][]float64) error {
	if len(rows) == 0 || len(rows[0]) == 0 {
		return errors.New("risk: empty covariance chunk")
	}
	p := len(rows[0])
	if len(s.mean) != 0 && len(s.mean) != p {
		return errors.New("risk: covariance dimension changed")
	}
	chunk := CovarianceStream{mean: make([]float64, p), m2: make([][]float64, p)}
	for i := range p {
		chunk.m2[i] = make([]float64, p)
	}
	for _, row := range rows {
		if len(row) != p {
			return errors.New("risk: ragged covariance chunk")
		}
		for _, x := range row {
			if !finiteScalar(x) {
				return errors.New("risk: nonfinite covariance chunk")
			}
		}
		chunk.count++
		n := float64(chunk.count)
		delta := make([]float64, p)
		for i, x := range row {
			delta[i] = x - chunk.mean[i]
			chunk.mean[i] += delta[i] / n
		}
		for i := range p {
			for j := 0; j <= i; j++ {
				chunk.m2[i][j] += delta[i] * (row[j] - chunk.mean[j])
				if !finiteScalar(chunk.m2[i][j]) {
					return errors.New("risk: covariance overflow")
				}
			}
		}
	}
	return s.Merge(&chunk)
}
func (s *CovarianceStream) Merge(other *CovarianceStream) error {
	if other == nil || other.count == 0 {
		return errors.New("risk: empty covariance merge")
	}
	p := len(other.mean)
	if s.count == 0 {
		s.mean = append([]float64(nil), other.mean...)
		s.m2 = make([][]float64, p)
		for i := range p {
			s.m2[i] = append([]float64(nil), other.m2[i]...)
		}
		s.count = other.count
		return nil
	}
	if s.count != 0 && len(s.mean) != p {
		return errors.New("risk: covariance merge dimensions")
	}
	if other.count > ^uint64(0)-s.count {
		return errors.New("risk: covariance count overflow")
	}
	count := s.count + other.count
	mean := make([]float64, p)
	m2 := make([][]float64, p)
	a, b, n := float64(s.count), float64(other.count), float64(count)
	for i := range p {
		m2[i] = make([]float64, p)
		base := 0.
		if s.count > 0 {
			base = s.mean[i]
		}
		delta := other.mean[i] - base
		mean[i] = base + delta*(b/n)
		if !finiteScalar(mean[i]) {
			return errors.New("risk: covariance mean overflow")
		}
		for j := 0; j <= i; j++ {
			prior, oldMean := 0., 0.
			if s.count > 0 {
				prior = s.m2[i][j]
				oldMean = s.mean[j]
			}
			m2[i][j] = prior + other.m2[i][j] + delta*(other.mean[j]-oldMean)*(a*(b/n))
			if !finiteScalar(m2[i][j]) {
				return errors.New("risk: covariance merge overflow")
			}
		}
	}
	s.count, s.mean, s.m2 = count, mean, m2
	return nil
}
func (s *CovarianceStream) Covariance() ([]float64, [][]float64, error) {
	if s.count < 2 {
		return nil, nil, errors.New("risk: covariance needs two rows")
	}
	p := len(s.mean)
	cov := make([][]float64, p)
	for i := range p {
		cov[i] = make([]float64, p)
	}
	for i := range p {
		for j := 0; j <= i; j++ {
			cov[i][j] = s.m2[i][j] / float64(s.count-1)
			cov[j][i] = cov[i][j]
		}
	}
	return append([]float64(nil), s.mean...), cov, nil
}

func finiteScalar(x float64) bool { return finiteAll(x) }
