// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "ncf/cli/args.hpp"

#include <charconv>
#include <cstdio>
#include <string>
#include <system_error>

namespace ncf::cli {

namespace {

[[nodiscard]] bool parse_u64(const std::string& text, std::uint64_t& out) {
  const bool hex = text.size() > 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X');
  const char* const last = text.data() + text.size();
  const auto result = std::from_chars(text.data() + (hex ? 2 : 0), last, out, hex ? 16 : 10);
  return result.ec == std::errc{} && result.ptr == last;
}

}  // namespace

Args::Args(int argc, char** argv) {
  for (int index = 1; index < argc; ++index) {
    const std::string token = argv[index];
    if (token.size() > 2 && token[0] == '-' && token[1] == '-') {
      const std::string name = token.substr(2);
      const auto equals = name.find('=');
      if (equals != std::string::npos) {
        options_.emplace_back(name.substr(0, equals), name.substr(equals + 1));
        continue;
      }
      if (index + 1 < argc) {
        const std::string next = argv[index + 1];
        if (next.size() < 2 || next[0] != '-' || (next[1] >= '0' && next[1] <= '9')) {
          options_.emplace_back(name, next);
          ++index;
          continue;
        }
      }
      options_.emplace_back(name, std::string{});
      continue;
    }
    if (role_.empty()) {
      role_ = token;
    } else {
      positionals_.push_back(token);
    }
  }
}

bool Args::has(const std::string& name) const {
  for (const auto& entry : options_) {
    if (entry.first == name) {
      return true;
    }
  }
  return false;
}

std::optional<std::string> Args::value(const std::string& name) const {
  for (const auto& entry : options_) {
    if (entry.first == name) {
      return entry.second;
    }
  }
  return std::nullopt;
}

std::string Args::value_or(const std::string& name, const std::string& fallback) const {
  const std::optional<std::string> found = value(name);
  return found.has_value() ? *found : fallback;
}

std::size_t Args::count(std::string_view name) const {
  std::size_t found = 0;
  for (const auto& entry : options_) {
    found += entry.first == name ? 1u : 0u;
  }
  return found;
}

bool Args::accept_only(std::initializer_list<std::string_view> names) {
  for (const auto& entry : options_) {
    bool known = false;
    bool takes_value = false;
    for (const std::string_view name : names) {
      const bool valued = !name.empty() && name.back() == '=';
      if (entry.first == (valued ? name.substr(0, name.size() - 1) : name)) {
        known = true;
        takes_value = valued;
      }
    }
    if (!known) {
      error_ = "unknown option --" + entry.first;
      return false;
    }
    if (takes_value && entry.second.empty()) {
      error_ = "option --" + entry.first + " needs a value";
      return false;
    }
    if (!takes_value && !entry.second.empty()) {
      error_ = "option --" + entry.first + " takes no value";
      return false;
    }
    if (count(entry.first) > 1) {
      error_ = "option --" + entry.first + " is given more than once";
      return false;
    }
  }
  if (!positionals_.empty()) {
    error_ = "unexpected argument " + positionals_.front();
    return false;
  }
  return true;
}

std::uint64_t Args::u64_or(const std::string& name, std::uint64_t fallback, bool& ok) const {
  const std::optional<std::string> found = value(name);
  if (!found.has_value()) {
    return fallback;
  }
  std::uint64_t parsed = 0;
  if (count(name) > 1 || !parse_u64(*found, parsed)) {
    ok = false;
    return fallback;
  }
  return parsed;
}

std::int64_t Args::i64_or(const std::string& name, std::int64_t fallback, bool& ok) const {
  const std::optional<std::string> found = value(name);
  if (!found.has_value()) {
    return fallback;
  }
  std::int64_t parsed = 0;
  const char* const last = found->data() + found->size();
  const auto result = std::from_chars(found->data(), last, parsed, 10);
  if (count(name) > 1 || result.ec != std::errc{} || result.ptr != last) {
    ok = false;
    return fallback;
  }
  return parsed;
}

std::vector<std::uint64_t> Args::id_list(const std::string& name, bool& ok) const {
  std::vector<std::uint64_t> out;
  const std::optional<std::string> found = value(name);
  if (!found.has_value()) {
    return out;
  }
  if (count(name) > 1) {
    ok = false;
    return out;
  }
  std::size_t begin = 0;
  while (true) {
    const std::size_t comma = found->find(',', begin);
    std::uint64_t parsed = 0;
    if (!parse_u64(found->substr(begin, comma == std::string::npos ? comma : comma - begin), parsed)) {
      ok = false;
      return {};
    }
    out.push_back(parsed);
    if (comma == std::string::npos) {
      return out;
    }
    begin = comma + 1;
  }
}

void Args::print_usage(const char* program, const char* text) {
  std::fprintf(stderr, "%s\n%s\n", program, text);
}

}  // namespace ncf::cli
