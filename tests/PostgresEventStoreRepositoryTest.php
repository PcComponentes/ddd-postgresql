<?php
declare(strict_types=1);

namespace PcComponentes\DddPostgreSQL\Tests;

use Doctrine\DBAL\Connection;
use Doctrine\DBAL\ParameterType;
use Doctrine\DBAL\Result;
use Doctrine\DBAL\Statement;
use PcComponentes\Ddd\Domain\Model\ValueObject\Uuid;
use PcComponentes\Ddd\Util\Message\Serialization\JsonApi\AggregateMessageStreamDeserializer;
use PcComponentes\Ddd\Util\Message\Serialization\MessageMappingRegistry;
use PcComponentes\DddPostgreSQL\Repository\PostgresEventStoreRepository;
use PHPUnit\Framework\TestCase;

final class PostgresEventStoreRepositoryTest extends TestCase
{
    public function testCountsEventsForTheRequestedAggregate(): void
    {
        $aggregateId = Uuid::from('f9913a8b-afd9-4ad9-816c-c3ff6ff3cb2f');
        $result = $this->createStub(Result::class);
        $result->method('fetchOne')->willReturn('2');

        $statement = $this->createMock(Statement::class);
        $statement->expects(self::once())
            ->method('bindValue')
            ->with('aggregateId', $aggregateId->value(), ParameterType::STRING);
        $statement->method('executeQuery')->willReturn($result);

        $connection = $this->createStub(Connection::class);
        $connection->method('prepare')->willReturn($statement);
        $deserializer = new AggregateMessageStreamDeserializer(new MessageMappingRegistry([]));
        $repository = new PostgresEventStoreRepository($connection, $deserializer);

        self::assertSame(2, $repository->countEventsFor($aggregateId));
    }
}
