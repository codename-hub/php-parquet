<?php
namespace codename\parquet\helper;

use DateTimeImmutable;
use DateTimeInterface;

use codename\parquet\data\Schema;

class OtherExtensions
{
  /**
   * static initializer function
   * @return void
   */
  public static function initialize() {
    static::$UnixEpoch = DateTimeImmutable::createFromFormat('U', 0); // new DateTimeImmutable(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);
  }

  /**
   * [private description]
   * @var DateTimeImmutable
   */
  private static $UnixEpoch = null;

  /**
   * [FromUnixDays description]
   * @param  int            $unixDays [description]
   * @return DateTimeInterface           [description]
   */
  public static function FromUnixDays(int $unixDays) : DateTimeInterface
  {
    return static::$UnixEpoch->setDate(1970, 1, 1 + $unixDays);
     // return UnixEpoch.AddDays(unixDays);
  }

  /**
   * [ToUnixDays description]
   * @param  DateTimeImmutable $dto [description]
   * @return int                    [description]
   */
  public static function ToUnixDays(DateTimeImmutable $dto): int
  {
    return (int)floor($dto->getTimestamp() / 86400);
  }

  /**
   * [FromUnixMilliseconds description]
   * @param  int               $unixMilliseconds [description]
   * @return DateTimeInterface                   [description]
   */
  public static function FromUnixMilliseconds(int $unixMilliseconds) : DateTimeInterface
  {
    return static::$UnixEpoch->setTime(0,0,0,$unixMilliseconds * 1000);
    // return UnixEpoch.AddMilliseconds(unixMilliseconds);
  }

  /**
   * [ToUnixMilliseconds description]
   * @param  DateTimeImmutable $dto [description]
   * @return int                    [description]
   */
  public static function ToUnixMilliseconds(DateTimeImmutable $dto): int
  {
    return $dto->getTimestamp() * 1000 + intdiv((int)$dto->format('u'), 1000);
  }


  /**
   * [FromUnixMicroseconds description]
   * @param  int               $unixMicroseconds [description]
   * @return DateTimeInterface                   [description]
   */
  public static function FromUnixMicroseconds(int $unixMicroseconds) : DateTimeInterface
  {
    return static::$UnixEpoch->setTime(0,0,0,$unixMicroseconds);
    // return UnixEpoch.AddMilliseconds(unixMilliseconds);
  }


  /**
   * [AddPath description]
   * @param  string[]|string|null    $s     [description]
   * @param  string|array   $parts [description]
   * @return string[]
   */
  public static function AddPath($s, $parts): array {
    $pathComponents = [];
    if($s !== null) {
      if(is_array($s)) {
        $pathComponents = $s;
      } else {
        $pathComponents[] = $s;
      }
    }

    if($parts !== null) {
      if(is_array($parts)) {
        $pathComponents = array_merge($pathComponents, array_filter($parts, function($p) { return $p !== null; }));
      } else {
        $pathComponents[] = $parts;
      }
    }

    // array_filter might leave keys/indices intact
    // we're stripping them out right here.
    return array_values($pathComponents);
  }
}

// Make sure we perform the pseudo-static class init.
OtherExtensions::initialize();
