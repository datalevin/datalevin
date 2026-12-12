#define __EMBEDDED_SOUFFLE__ 1
#include "task.cpp"
#include <chrono>
#include <iomanip>
#include <iostream>
#include <memory>
#include <vector>

using namespace souffle;
using Clock = std::chrono::steady_clock;

static_assert(sizeof(RamFloat) == 8, "Use a 64-bit build of Souffle");

template <typename T>
void run(SouffleProgram& program, Relation& result) {
    const auto start = Clock::now();
    program.runAll("", "", false, true);
    std::vector<std::pair<RamSigned, T>> rows;
    rows.reserve(result.size());
    for (auto& tuple : result) {
        RamSigned i;
        T value;
        tuple >> i >> value;
        rows.emplace_back(i, value);
    }
    const std::chrono::duration<double, std::milli> ms = Clock::now() - start;
    std::cout << std::setprecision(17) << ms.count() << '\n';
    for (const auto& [i, value] : rows) {
        std::cout << i << '\t' << value << '\n';
    }
}

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    std::unique_ptr<SouffleProgram> program(
        ProgramFactory::newInstance("task"));
    if (!program) return 2;
    program->setNumThreads(1);
    program->loadAll(argv[1]);
    auto* result = program->getRelation("result");
    if (!result) return 2;
    if (*result->getAttrType(1) == 'i') {
        run<RamSigned>(*program, *result);
    } else {
        run<RamFloat>(*program, *result);
    }
}
