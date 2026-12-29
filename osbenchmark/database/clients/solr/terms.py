# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The ``{!terms}`` filter for a list of values."""

# {!terms} splits its value on the separator, a comma unless told otherwise. A value that holds the separator
# is cut in two and matches other documents than the value does, so the first separator that occurs in no value
# is written out.
_TERMS_SEPARATORS = (",", "|", "\x1f")


def terms_filter(field: str, values: list) -> str:
    """``{!terms f=field}v1,v2,...``, with a ``separator`` when a value contains the comma."""
    texts = [str(v) for v in values]
    for separator in _TERMS_SEPARATORS:
        if not any(separator in text for text in texts):
            break
    else:
        raise ValueError(f"the terms values of '{field}' contain every separator that {{!terms}} could use")
    local = "" if separator == "," else f" separator='{separator}'"
    return f"{{!terms f={field}{local}}}{separator.join(texts)}"
