#ifndef ASTRA_PACKET_RNG_H
#define ASTRA_PACKET_RNG_H

#include <array>
#include <cstdint>

namespace packet {
namespace random {
using State = std::array<uint64_t, 3>;
using Matrix = std::array<State, 3>;

// Integer MRG32k3a. The aligned profile uses seed 1, substream 1 and
// the first value of each successive stream, matching the pinned reference.
template <uint64_t Mod> Matrix power(Matrix square, unsigned squarings) {
    while (squarings--) {
        Matrix next{};
        for (unsigned i = 0; i < 3; ++i) {
            for (unsigned j = 0; j < 3; ++j) {
                for (unsigned k = 0; k < 3; ++k) {
                    next[i][j] += square[i][k] * square[k][j] % Mod;
                }
                next[i][j] %= Mod;
            }
        }
        square = next;
    }
    return square;
}

template <uint64_t Mod> State advance(const Matrix& matrix, const State& state) {
    State next{};
    for (unsigned i = 0; i < 3; ++i) {
        for (unsigned j = 0; j < 3; ++j) {
            next[i] += matrix[i][j] * state[j] % Mod;
        }
        next[i] %= Mod;
    }
    return next;
}

class Streams {
    static constexpr uint64_t m1 = 4294967087, m2 = 4294944443;
    static constexpr Matrix a1{{{0, 1, 0}, {0, 0, 1}, {m1 - 810728, 1403580, 0}}};
    static constexpr Matrix a2{{{0, 1, 0}, {0, 0, 1}, {m2 - 1370589, 0, 527612}}};
    State first = advance<m1>(power<m1>(a1, 76), {1, 1, 1});
    State second = advance<m2>(power<m2>(a2, 76), {1, 1, 1});

public:
    double next() {
        static const Matrix stream1 = power<m1>(a1, 127);
        static const Matrix stream2 = power<m2>(a2, 127);
        const int64_t p = (int64_t(first[1]) * 1403580 - int64_t(first[0]) * 810728) % int64_t(m1);
        const int64_t q = (int64_t(second[2]) * 527612 - int64_t(second[0]) * 1370589) % int64_t(m2);
        const int64_t gap = (p < 0 ? p + int64_t(m1) : p) - (q < 0 ? q + int64_t(m2) : q);
        first = advance<m1>(stream1, first);
        second = advance<m2>(stream2, second);
        return double(gap > 0 ? gap : gap + int64_t(m1)) * (1.0 / double(m1 + 1));
    }
};
}
}
#endif
