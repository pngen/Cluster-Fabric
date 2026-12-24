// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.
//
// Child processes for the tests. A test waits for a line of a process or for its
// end, never for a time, and whatever a test started ends with it.

#ifndef CLUSTER_FABRIC_TESTS_PROCESS_HPP
#define CLUSTER_FABRIC_TESTS_PROCESS_HPP

#define WIN32_LEAN_AND_MEAN
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#include <string>
#include <vector>

#include "harness.hpp"

namespace cf_test {

/// Kills every child when the test process ends, however it ends.
inline HANDLE child_job() {
  static const HANDLE job = []() {
    const HANDLE created = ::CreateJobObjectA(nullptr, nullptr);
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    ::SetInformationJobObject(created, JobObjectExtendedLimitInformation, &limits,
                              static_cast<DWORD>(sizeof(limits)));
    return created;
  }();
  return job;
}

class Child {
 public:
  Child(const std::string& executable, const std::vector<std::string>& arguments) {
    std::string line = "\"" + executable + "\"";
    for (const std::string& argument : arguments) {
      line += " \"" + argument + "\"";
    }
    SECURITY_ATTRIBUTES inherit{};
    inherit.nLength = static_cast<DWORD>(sizeof(inherit));
    inherit.bInheritHandle = TRUE;
    HANDLE writer = nullptr;
    if (::CreatePipe(&output_, &writer, &inherit, 0) == 0) {
      CF_FAIL("CreatePipe failed: " + std::to_string(::GetLastError()));
    }
    ::SetHandleInformation(output_, HANDLE_FLAG_INHERIT, 0);
    STARTUPINFOA startup{};
    startup.cb = static_cast<DWORD>(sizeof(startup));
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdOutput = writer;
    startup.hStdError = writer;
    const BOOL started = ::CreateProcessA(nullptr, line.data(), nullptr, nullptr, TRUE,
                                          CREATE_NO_WINDOW | CREATE_SUSPENDED, nullptr, nullptr,
                                          &startup, &info_);
    const DWORD error = ::GetLastError();
    ::CloseHandle(writer);
    if (started == 0) {
      CF_FAIL("CreateProcess failed for " + executable + ": " + std::to_string(error));
    }
    ::AssignProcessToJobObject(child_job(), info_.hProcess);
    ::ResumeThread(info_.hThread);
  }

  Child(const Child&) = delete;
  Child& operator=(const Child&) = delete;

  ~Child() {
    ::TerminateProcess(info_.hProcess, 1);
    ::WaitForSingleObject(info_.hProcess, INFINITE);
    ::CloseHandle(info_.hThread);
    ::CloseHandle(info_.hProcess);
    ::CloseHandle(output_);
  }

  /// Everything the process still prints until it ends, and its exit code.
  int wait(std::string* text = nullptr) {
    std::string current;
    while (read_line(current)) {
      if (text != nullptr) {
        *text += current + "\n";
      }
    }
    ::WaitForSingleObject(info_.hProcess, INFINITE);
    DWORD code = 0;
    ::GetExitCodeProcess(info_.hProcess, &code);
    return static_cast<int>(code);
  }

 private:
  bool read_line(std::string& out) {
    out.clear();
    char c = 0;
    DWORD count = 0;
    while (::ReadFile(output_, &c, 1, &count, nullptr) != 0 && count == 1) {
      if (c == '\n') {
        return true;
      }
      if (c != '\r') {
        out.push_back(c);
      }
    }
    return !out.empty();
  }

  PROCESS_INFORMATION info_{};
  HANDLE output_ = nullptr;
};

}  // namespace cf_test

#endif  // CLUSTER_FABRIC_TESTS_PROCESS_HPP
