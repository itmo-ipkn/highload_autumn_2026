#include <charconv>
#include <cmath>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <userver/clients/dns/component.hpp>
#include <userver/components/component.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/server/handlers/exceptions.hpp>
#include <userver/server/handlers/http_handler_json_base.hpp>
#include <userver/server/handlers/ping.hpp>
#include <userver/storages/redis/client.hpp>
#include <userver/storages/redis/component.hpp>
#include <userver/storages/redis/exception.hpp>
#include <userver/storages/secdist/component.hpp>
#include <userver/storages/secdist/provider_component.hpp>
#include <userver/testsuite/testsuite_support.hpp>
#include <userver/utils/daemon_run.hpp>

namespace {

namespace json = userver::formats::json;
namespace handlers = userver::server::handlers;
namespace redis = userver::storages::redis;

constexpr char kLeaderboardKey[] = "leaderboard";

json::Value MakeEntry(const std::string& user_id, double score) {
    json::ValueBuilder entry(json::Type::kObject);
    entry["user_id"] = user_id;
    entry["score"] = score;
    return entry.ExtractValue();
}

[[noreturn]] void ReportRedisFailure(const redis::Exception& error) {
    throw handlers::ExceptionWithCode<handlers::HandlerErrorCode::kBadGateway>{
        handlers::ExternalBody{"Redis command failed"},
        handlers::InternalMessage{error.what()}};
}

class SetScore final : public handlers::HttpHandlerJsonBase {
public:
    static constexpr std::string_view kName = "handler-set-score";

    SetScore(const userver::components::ComponentConfig& config,
             const userver::components::ComponentContext& context)
        : HttpHandlerJsonBase(config, context),
          redis_(context.FindComponent<userver::components::Redis>().GetClient("leaderboard")) {}

    json::Value HandleRequestJsonThrow(const HttpRequest& request, const json::Value& body,
                                       RequestContext&) const override {
        if (!body.IsObject() || !body.HasMember("score") || !body["score"].IsNumber()) {
            throw handlers::ClientError{handlers::ExternalBody{"score must be a finite JSON number"}};
        }
        const auto score = body["score"].As<double>();
        if (!std::isfinite(score)) {
            throw handlers::ClientError{handlers::ExternalBody{"score must be a finite JSON number"}};
        }

        const auto& user_id = request.GetPathArg("user_id");
        try {
            redis_->Zadd(kLeaderboardKey, score, user_id, {}).Get();
        } catch (const redis::Exception& error) {
            ReportRedisFailure(error);
        }
        return MakeEntry(user_id, score);
    }

private:
    std::shared_ptr<redis::Client> redis_;
};

class GetTop final : public handlers::HttpHandlerJsonBase {
public:
    static constexpr std::string_view kName = "handler-get-top";

    GetTop(const userver::components::ComponentConfig& config,
           const userver::components::ComponentContext& context)
        : HttpHandlerJsonBase(config, context),
          redis_(context.FindComponent<userver::components::Redis>().GetClient("leaderboard")) {}

    json::Value HandleRequestJsonThrow(const HttpRequest& request, const json::Value&,
                                       RequestContext&) const override {
        std::int64_t limit = 10;
        if (request.HasArg("limit")) {
            const auto& argument = request.GetArg("limit");
            const auto end = argument.data() + argument.size();
            const auto result = std::from_chars(argument.data(), end, limit);
            if (result.ec != std::errc{} || result.ptr != end || limit <= 0) {
                throw handlers::ClientError{handlers::ExternalBody{"limit must be a positive integer"}};
            }
        }

        json::ValueBuilder top(json::Type::kArray);
        try {
            const auto entries = redis_->GenericCommand<std::vector<redis::MemberScore>>(
                "zrevrange", {kLeaderboardKey, "0", std::to_string(limit - 1), "WITHSCORES"}, 0, {}
            ).Get("ZREVRANGE WITHSCORES");
            for (const auto& entry : entries) {
                top.PushBack(MakeEntry(entry.member, entry.score));
            }
        } catch (const redis::Exception& error) {
            ReportRedisFailure(error);
        }
        return top.ExtractValue();
    }

private:
    std::shared_ptr<redis::Client> redis_;
};

}  // namespace

int main(int argc, char* argv[]) {
    auto components = userver::components::MinimalServerComponentList()
                          .Append<userver::server::handlers::Ping>()
                          .Append<userver::clients::dns::Component>()
                          .Append<userver::components::DefaultSecdistProvider>()
                          .Append<userver::components::Secdist>()
                          .Append<userver::components::TestsuiteSupport>()
                          .Append<userver::components::Redis>()
                          .Append<SetScore>()
                          .Append<GetTop>();
    return userver::utils::DaemonMain(argc, argv, components);
}
