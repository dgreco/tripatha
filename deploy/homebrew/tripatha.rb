# Copyright 2026 David Greco
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

class Tripatha < Formula
  desc "High-performance RDF 1.1/1.2 & SPARQL 1.1/1.2 triple store (native standalone executable)"
  homepage "https://dgreco.github.io/tripatha/"
  version "1.1.16"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/dgreco/tripatha/releases/download/v#{version}/tripatha-#{version}-macos-arm64.tar.gz"
      # Replace with the release SHA-256 from GitHub Releases checksums.txt when tapping
      sha256 :no_check
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/dgreco/tripatha/releases/download/v#{version}/tripatha-#{version}-linux-arm64.tar.gz"
      sha256 :no_check
    end
    on_intel do
      url "https://github.com/dgreco/tripatha/releases/download/v#{version}/tripatha-#{version}-linux-x86_64.tar.gz"
      sha256 :no_check
    end
  end

  def install
    bin.install "tripatha"
  end

  def caveats
    <<~EOS
      Start a standalone embedded RocksDB SPARQL 1.1/1.2 server:
        tripatha -Xms1g -Xmx1g --tripatha.rocksdb.path=#{var}/tripatha

      Then open the built-in YASGUI query UI at http://localhost:8080/
      or Swagger/OpenAPI docs at http://localhost:8080/docs
    EOS
  end

  test do
    assert_match "Tripatha", shell_output("#{bin}/tripatha --help 2>&1", 1)
  end
end
