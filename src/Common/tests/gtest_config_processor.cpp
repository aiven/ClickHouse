#include <Common/Config/ConfigProcessor.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Poco/Timestamp.h>
#include <Poco/Util/XMLConfiguration.h>
#include <base/scope_guard.h>
#include <gtest/gtest.h>
#include <filesystem>
#include <unistd.h>


TEST(Common, ConfigProcessorManyElements)
{
    namespace fs = std::filesystem;

    auto path = fs::path("/tmp/test_config_processor/");

    fs::create_directories(path);
    fs::create_directories(path / "config.d");
    SCOPE_EXIT({ fs::remove_all(path); });

    auto config_file = std::make_unique<Poco::File>(path / "config.xml");

    constexpr size_t element_count = 1000000;

    {
        DB::WriteBufferFromFile out(config_file->path());
        writeString("<clickhouse>\n", out);
        for (size_t i = 0; i < element_count; ++i)
            writeString("<x><name>" + std::to_string(i) + "</name></x>\n", out);
        writeString("</clickhouse>\n", out);
        out.finalize();
    }

    Poco::Timestamp load_start;

    DB::ConfigProcessor processor(config_file->path(), /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    bool has_zk_includes = {};
    DB::XMLDocumentPtr config_xml = processor.processConfig(&has_zk_includes);
    DB::ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

    float load_elapsed_ms = static_cast<float>(Poco::Timestamp() - load_start) / 1000.0f;
    std::cerr << "Config loading took " << load_elapsed_ms << " ms" << std::endl;

    ASSERT_EQ("0", configuration->getString("x.name"));
    ASSERT_EQ("1", configuration->getString("x[1].name"));
    constexpr size_t last = element_count - 1;
    ASSERT_EQ(std::to_string(last), configuration->getString("x[" + std::to_string(last) + "].name"));

    /// More that 5 min is way too slow
    ASSERT_LE(load_elapsed_ms, 300*1000);

    Poco::Timestamp enumerate_start;

    Poco::Util::AbstractConfiguration::Keys keys;
    configuration->keys("", keys);

    float enumerate_elapsed_ms = static_cast<float>(Poco::Timestamp() - enumerate_start) / 1000.0f;
    std::cerr << "Key enumeration took " << enumerate_elapsed_ms << " ms" << std::endl;

    ASSERT_EQ(element_count, keys.size());
    ASSERT_EQ("x", keys[0]);
    ASSERT_EQ("x[1]", keys[1]);

    /// More that 5 min is way too slow
    ASSERT_LE(enumerate_elapsed_ms, 300*1000);
}

/// Aiven patch N10: the check itself is compiled into every build, only `clickhouse-server` built with
/// `ALLOW_NON_ROOT_WRITABLE_CONFIG=0` turns it on, so it is tested here directly.
TEST(Common, ConfigProcessorRequireRootOwnedConfigFiles)
{
    namespace fs = std::filesystem;

    auto path = fs::temp_directory_path() / ("test_config_processor_root_owned_" + std::to_string(getpid()));
    fs::create_directories(path / "config.d");
    SCOPE_EXIT({
        DB::ConfigProcessor::setRequireRootOwnedConfigFiles(false);
        fs::remove_all(path);
    });
    /// World-writable, so the files must be refused whatever user runs the test, root included.
    fs::permissions(path / "config.d", fs::perms::all);

    auto write_file = [](const fs::path & file, const std::string & content)
    {
        DB::WriteBufferFromFile out(file.string());
        writeString(content, out);
        out.finalize();
    };
    write_file(path / "config.xml", "<clickhouse><x>1</x></clickhouse>\n");
    write_file(path / "config.d" / "planted.xml", "<clickhouse><y>2</y></clickhouse>\n");

    auto load = [&]
    {
        DB::ConfigProcessor processor((path / "config.xml").string(), /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
        return processor.loadConfig().configuration;
    };

    ASSERT_EQ("2", load()->getString("y"));

    DB::ConfigProcessor::setRequireRootOwnedConfigFiles(true);
    try
    {
        load();
        FAIL() << "a config file in a world-writable directory was loaded";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_NE(std::string::npos, e.message().find("must be owned by root and not writable by group or others")) << e.message();
    }
}
