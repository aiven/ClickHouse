#include <Loggers/OwnFormattingChannel.h>
#include <Loggers/OwnPatternFormatter.h>
#include <Loggers/SystemdJournalChannel.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}


OwnFormattingChannel::OwnFormattingChannel(Poco::AutoPtr<OwnPatternFormatter> pFormatter_, Poco::AutoPtr<Poco::Channel> pChannel_)
    : pFormatter(pFormatter_)
    , pChannel(pChannel_)
{
    if (!pFormatter_)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Formatter cannot be null");
    if (!pChannel_)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Channel cannot be null");
    journal_channel = dynamic_cast<SystemdJournalChannel *>(pChannel.get());
}

void OwnFormattingChannel::setChannel(Poco::AutoPtr<Poco::Channel> pChannel_)
{
    if (!pChannel_)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Channel cannot be null");
    pChannel = pChannel_;
    journal_channel = dynamic_cast<SystemdJournalChannel *>(pChannel.get());
}

void OwnFormattingChannel::logExtended(const ExtendedLogMessage & msg)
{
    std::string text;
    pFormatter->formatExtended(msg, text);
    /// Aiven `068`: with asynchronous logging this runs on the logging thread, so the query id,
    /// thread and time for the journal's fields can only come from `msg`.
    if (journal_channel)
    {
        journal_channel->logFormatted(msg, text);
        return;
    }
    pChannel->log(Poco::Message(*msg.base, text));
}

void OwnFormattingChannel::log(const Poco::Message &)
{
    throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "OwnFormattingChannel called with Poco::Message instead of ExtendedLogMessage");
}

void OwnFormattingChannel::log(Poco::Message && msg)
{
    std::string text;
    ExtendedLogMessage extended(msg);
    pFormatter->formatExtended(extended, text);
    msg.setText(text);
    pChannel->log(std::move(msg));
}

OwnFormattingChannel::~OwnFormattingChannel() = default;

}
