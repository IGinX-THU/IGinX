#
# IGinX - the polystore system with high performance
# Copyright (C) Tsinghua University
# TSIGinX@gmail.com
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License as published by the Free Software Foundation; either
# version 3 of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program; if not, write to the Free Software Foundation,
# Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
#

FROM maven:3-amazoncorretto-8 AS builder
COPY . /root/iginx
WORKDIR /root/iginx
RUN mvn clean package -pl client -am -Dmaven.test.skip=true -P-format -e

FROM eclipse-temurin:11-jre
COPY --from=builder /root/iginx/client/target/iginx-client-0.10.0-SNAPSHOT/ /iginx_client/

RUN mkdir -p /iginx_client/logs
RUN mkdir -p /iginx_client/data
VOLUME /iginx_client/logs
ENV PATH="/iginx_client/sbin/:${PATH}"
ENTRYPOINT ["tail", "-f", "/dev/null"]