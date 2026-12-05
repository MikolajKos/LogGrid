#include "config/EnvConfig.hpp"

#include <cstdlib>
#include <gtest/gtest.h>
#include <stdexcept>
#include <string>

TEST(EnvConfigTest, MissingValueGivesDefault) {
    auto value = EnvConfig::ParseEnvValue(nullptr, 5, 1, 1000);
    ASSERT_TRUE(value);
    EXPECT_EQ(*value, 5u);
}

TEST(EnvConfigTest, EmptyValueGivesDefault) {
    auto value = EnvConfig::ParseEnvValue("", 5, 1, 1000);
    ASSERT_TRUE(value);
    EXPECT_EQ(*value, 5u);
}

TEST(EnvConfigTest, ValueInRangeIsParsed) {
    auto value = EnvConfig::ParseEnvValue("128", 5, 1, 1000);
    ASSERT_TRUE(value);
    EXPECT_EQ(*value, 128u);
}

TEST(EnvConfigTest, RangeBoundsAreAccepted) {
    auto low = EnvConfig::ParseEnvValue("1", 5, 1, 1000);
    ASSERT_TRUE(low);
    EXPECT_EQ(*low, 1u);

    auto high = EnvConfig::ParseEnvValue("1000", 5, 1, 1000);
    ASSERT_TRUE(high);
    EXPECT_EQ(*high, 1000u);
}

TEST(EnvConfigTest, ValueOutOfRangeIsRejected) {
    EXPECT_FALSE(EnvConfig::ParseEnvValue("0", 5, 1, 1000));
    EXPECT_FALSE(EnvConfig::ParseEnvValue("1001", 5, 1, 1000));
}

// The whole text must be a number: trailing or leading characters are not ignored
TEST(EnvConfigTest, NonNumericValueIsRejected) {
    EXPECT_FALSE(EnvConfig::ParseEnvValue("abc", 5, 1, 1000));
    EXPECT_FALSE(EnvConfig::ParseEnvValue("5abc", 5, 1, 1000));
    EXPECT_FALSE(EnvConfig::ParseEnvValue(" 5", 5, 1, 1000));
}

TEST(EnvConfigTest, NegativeValueIsRejected) {
    EXPECT_FALSE(EnvConfig::ParseEnvValue("-1", 5, 1, 1000));
}

// Above 2^64 - 1 from_chars reports result_out_of_range instead of wrapping around
TEST(EnvConfigTest, ValueAboveUint64IsRejected) {
    EXPECT_FALSE(EnvConfig::ParseEnvValue("99999999999999999999999", 5, 1, 1000));
}

// The only test that changes the environment of the test process, so it uses
// a variable name nothing else reads and removes it again
TEST(EnvConfigTest, InvalidVariableThrowsWithItsName) {
    constexpr const char* kName = "LOGGRID_TEST_ONLY";
    ASSERT_EQ(setenv(kName, "abc", 1), 0);

    try {
        EnvConfig::ReadEnvNumber(kName, 5, 1, 1000);
        ADD_FAILURE() << "ReadEnvNumber did not throw for an invalid value";
    }
    catch (const std::invalid_argument& e) {
        EXPECT_NE(std::string(e.what()).find(kName), std::string::npos) << e.what();
    }

    unsetenv(kName);
}

TEST(EnvConfigTest, UnsetVariableGivesDefault) {
    unsetenv("LOGGRID_TEST_ONLY");
    EXPECT_EQ(EnvConfig::ReadEnvNumber("LOGGRID_TEST_ONLY", 5, 1, 1000), 5u);
}
